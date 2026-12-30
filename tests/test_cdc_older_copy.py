"""An older copy of a project folder, such as a backup or the one left on another computer. It shares the replication slot
with the newest one, so what that has confirmed can't be read here any more: replication must stop, not go on without it."""

import shutil
from contextlib import nullcontext

import psycopg
import pytest
from test_app_cdc import app, click
from test_cdc_postgres import FILL, S3, SIMPLE, pytestmark, src  # noqa: F401  (src is a fixture)

import pg2lake
from pg2lake.cdc import CDC, CDCError, iceberg, move, recovery, replications, state
from pg2lake.cdc.main import UsedElsewhere
from pg2lake.cli.main import main
from pg2lake.copies import lakehouse
from pg2lake.storage import iceberg_files
from pg2lake.sources.postgres import replication as postgres

STOPPED = "Another copy of it has probably gone on"
on_disk = pytest.mark.skipif(bool(S3), reason="the copies of the folder must have files of their own")


class Copies:
    """The project folder, and other states of it to put in its place. They hold full paths, so the place must be the same."""

    def __init__(self, src):
        self.src, self.home = src, src.lake.settings.home

    def keep(self, name):
        """Keep a copy of the folder as it is now."""
        shutil.copytree(self.home, self.home.with_name(name))

    def use(self, name, instead):
        """Put a kept copy in place, and keep the present one as `instead`."""
        self.src.lake.close()
        self.home.rename(self.home.with_name(instead))
        self.home.with_name(name).rename(self.home)
        s = self.src.lake.settings
        self.src.lake = pg2lake.connect(s.dsn, schema=s.schema, home=s.home)
        self.src.cdc = self.src.lake.cdc()


@pytest.fixture
def older(src, tmp_path):  # noqa: F811
    """The project folder is an older copy: a newer one has applied 19 deletes since."""
    s = src.lake.settings
    src.lake.close()
    src.lake = pg2lake.connect(s.dsn, schema=s.schema, home=tmp_path / "project")
    src.cdc = src.lake.cdc()
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    copies = Copies(src)
    copies.keep("older")
    src.sql("DELETE FROM t WHERE id < 20")
    src.cdc.run_once()
    copies.use("older", instead="newest")
    return copies


@on_disk
def test_recovery_does_not_start_it(src, older):  # noqa: F811
    """After a restart of the computer. It mustn't suggest a new copy either, which would take the newest one's slot."""
    s = src.lake.settings
    outcome = recovery.recover(s)
    assert outcome.state == recovery.FAILED and STOPPED in outcome.message and "Use the newest copy" in outcome.message
    assert not state.runner_active(s.warehouse)
    older.use("newest", instead="older")


@on_disk
def test_it_stops_and_writes_nothing(src, older):  # noqa: F811
    s = src.lake.settings
    before, plan = lakehouse.versions(s), state.load(s.warehouse).position
    src.sql("INSERT INTO t VALUES (9000, 'later', 1)")
    for action in (src.cdc.run_once, src.cdc.run_once, src.cdc.snapshot, src.cdc.pending):
        with pytest.raises(UsedElsewhere, match=STOPPED):
            action()
    assert lakehouse.versions(s) == before and state.load(s.warehouse).position == plan
    assert [r["status"] for r in src.lake.verify("t", engines="duckdb")] == ["failed"]
    with pytest.raises(UsedElsewhere, match=STOPPED):
        src.cdc.pending(limit=1)                               # stops reading before the end of the round
    assert src.cdc.status()["read_elsewhere"]

    older.use("newest", instead="older")                       # which isn't affected
    assert not src.cdc.status()["read_elsewhere"]
    src.check("t")


@on_disk
def test_it_stops_even_if_the_newer_one_found_no_changes_to_the_tables(src, tmp_path):  # noqa: F811
    """Something may have been in between: the older copy can't tell."""
    src.sql(SIMPLE, FILL, "CREATE TABLE other (i int)")
    src.cdc.init(["t"])
    copies = Copies(src)
    plan = state.load(src.lake.settings.warehouse)
    src.sql("INSERT INTO other VALUES (1)")
    src.cdc.run_once()
    now = state.load(src.lake.settings.warehouse)
    state.save(copies.home / "warehouse", plan)
    with pytest.raises(UsedElsewhere, match=STOPPED):
        src.cdc.run_once()
    state.save(copies.home / "warehouse", now)
    src.check("t")


@on_disk
def test_removing_it_would_end_the_newer_one(src, older, capsys):  # noqa: F811
    s = src.lake.settings
    for action in (src.cdc.drop, lambda: src.cdc.move(str(s.home / "elsewhere"))):
        with pytest.raises(UsedElsewhere, match="cdc drop --force"):
            action()
    assert not (s.home / "elsewhere").exists()
    assert src.slots() == 1 and state.load(s.warehouse)
    where = ["--url", s.dsn, "--schema", s.schema, "--home", str(s.home)]
    with pytest.raises(SystemExit) as ended:
        main(["cdc", "status", *where])
    assert ended.value.code == 1 and "another copy of this project" in capsys.readouterr().out
    src.sql("CREATE TABLE second (id int PRIMARY KEY)")
    src.lake.cdc("second").init(["second"])
    assert [r.status for r in replications.listing(s)[0]] == [replications.ELSEWHERE, replications.STOPPED]
    with pytest.raises(SystemExit) as ended:                   # now a list
        main(["cdc", "status", *where])
    assert ended.value.code == 1 and replications.ELSEWHERE in capsys.readouterr().out
    src.lake.cdc("second").drop()
    main(["cdc", "drop", "--force", "--replication", "main", *where])
    assert src.slots() == 0 and state.load(s.warehouse) is None
    src.cdc.init(["t"], replace=True)
    src.check("t")


@on_disk
def test_removing_it_in_the_interface(src, older, press):  # noqa: F811
    at = app(src.lake.settings)
    press(at)                                                  # open it from the list
    assert any("Another copy" in e.value for e in at.error)    # said before anything is tried
    at.checkbox[0].check().run()
    click(at, "Stop replicating")
    assert src.slots() == 1 and any("Another copy" in w.value for w in at.warning)
    assert next(b for b in at.button if b.label == "Stop replicating").disabled
    next(c for c in at.checkbox if "no longer exists" in c.label).check().run()
    click(at, "Stop replicating")
    assert src.slots() == 0 and state.load(src.lake.settings.warehouse) is None


@on_disk
def test_a_copy_from_the_middle_of_a_move_deletes_nothing(src, tmp_path, monkeypatch):  # noqa: F811
    """It would tidy up the move by deleting the new folder, which the newest one uses by now."""
    s = src.lake.settings
    src.lake.close()
    src.lake = pg2lake.connect(s.dsn, schema=s.schema, home=tmp_path / "project")
    src.cdc = src.lake.cdc()
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=str(tmp_path / "old disk"))
    copies, switch, new = Copies(src), move._switch, tmp_path / "new disk"

    def keep_a_copy(*a):
        """Everything is copied, but the tables aren't switched yet."""
        copies.keep("older")
        return switch(*a)

    with monkeypatch.context() as m:
        m.setattr(move, "_switch", keep_a_copy)
        src.cdc.move(str(new))
    src.sql("DELETE FROM t WHERE id < 20")
    src.cdc.run_once()
    copies.use("older", instead="newest")
    files = set(iceberg_files.listing(str(new)))
    for action in (src.cdc.run_once, src.cdc.drop, lambda: src.cdc.configure(every_s=60),
                   lambda: src.cdc.move(str(tmp_path / "third disk"))):
        with pytest.raises(UsedElsewhere, match="Another copy of this project"):
            action()
    assert files and set(iceberg_files.listing(str(new))) == files and src.slots() == 1
    copies.use("newest", instead="older")
    src.check("t")


@on_disk
@pytest.mark.parametrize("fails", [False, True])
def test_another_copy_goes_on_during_a_move(src, tmp_path, monkeypatch, fails):  # noqa: F811
    """The old files are still needed there, also if the end of the move fails and is made up for."""
    src.sql(SIMPLE, FILL)
    old = tmp_path / "old disk"
    src.cdc.init(["t"], folder=str(old))
    s, switch, before = src.lake.settings, move._switch, set(iceberg_files.listing(str(old)))

    def after_the_other_one(*a):
        """The slot moves while the files are copied."""
        with postgres.connect(s) as other:
            src.sql("DELETE FROM t WHERE id < 20")
            postgres.confirm(other, state.load(s.warehouse).slot, postgres.current_position(other)[0])
        return switch(*a)

    finish, calls = move._finish, []

    def fail_once(*a):
        """The tables are switched already."""
        calls.append(1)
        if fails and len(calls) == 1:
            raise RuntimeError("crash")
        finish(*a)

    with monkeypatch.context() as m:
        m.setattr(move, "_switch", after_the_other_one)
        m.setattr(move, "_finish", fail_once)
        with pytest.raises(RuntimeError, match="crash") if fails else nullcontext():
            src.cdc.move(str(tmp_path / "new disk"), delete_old=True)
    assert len(calls) == 1 + fails and src.cdc.status()["folder"] == str(tmp_path / "new disk")
    with pytest.raises(UsedElsewhere, match="Another copy of this project"):
        src.cdc.run_once()
    assert before and set(iceberg_files.listing(str(old))) >= before
    src.cdc.drop(force=True)


@on_disk
def test_postgres_is_away_when_the_old_files_would_be_deleted(src, tmp_path, monkeypatch):  # noqa: F811
    """The move is done. The next run deletes them."""
    src.sql(SIMPLE, FILL)
    old = tmp_path / "old disk"
    src.cdc.init(["t"], folder=str(old))
    check, calls = CDC.check_newest, []

    def away(self, conn=None):
        """The second time, after the copying, there is no connection."""
        calls.append(1)
        if len(calls) == 2:
            raise psycopg.OperationalError("no connection")
        return check(self, conn)

    with monkeypatch.context() as m:
        m.setattr(CDC, "check_newest", away)
        src.cdc.move(str(tmp_path / "new disk"), delete_old=True)
    assert iceberg_files.listing(str(old))
    src.check("t")
    assert not iceberg_files.listing(str(old))


@on_disk
@pytest.mark.parametrize("when", ["before the slot", "while copying"])
def test_a_copy_from_the_first_snapshot_does_not_remove_the_slot(src, tmp_path, monkeypatch, press, when):  # noqa: F811
    s = src.lake.settings
    src.lake.close()
    src.lake = pg2lake.connect(s.dsn, schema=s.schema, home=tmp_path / "project")
    src.cdc = src.lake.cdc()
    src.sql(SIMPLE, FILL)
    copies = Copies(src)
    module, name = (postgres, "create_slot") if when == "before the slot" else (iceberg, "write_snapshots")
    real = getattr(module, name)

    def keep_a_copy(*a):
        """The plan is saved, but not much more."""
        copies.keep("older")
        return real(*a)

    with monkeypatch.context() as m:
        m.setattr(module, name, keep_a_copy)
        src.cdc.init(["t"])
    src.sql("DELETE FROM t WHERE id < 20")
    src.cdc.run_once()
    copies.use("older", instead="newest")
    for action in (src.cdc.drop, src.cdc.status, lambda: src.cdc.init(["t"], replace=True)):
        with pytest.raises(UsedElsewhere, match="Another copy of this project"):
            action()
    at = app(src.lake.settings)
    press(at)
    assert "Stop replicating" in [b.label for b in at.button]
    assert src.slots() == 1
    copies.use("newest", instead="older")
    src.check("t")


def test_a_run_at_the_same_time_is_no_other_copy(src, monkeypatch):  # noqa: F811
    """status() doesn't hold the lock, so the schedule can go on between its loading of the plan and its asking Postgres."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    s, ask, busy = src.lake.settings, postgres.slot_status, []

    def run_first(*a):
        """A run just before the slot is looked at."""
        if not busy:
            busy.append(1)
            src.sql("DELETE FROM t WHERE id < 20")
            CDC(s).run_once()
            busy.clear()
        return ask(*a)

    with monkeypatch.context() as m:
        m.setattr(postgres, "slot_status", run_first)
        assert not src.cdc.status()["read_elsewhere"]
        assert [r.status for r in replications.listing(s)[0]] == [replications.STOPPED]
    src.check("t")


def test_reading_on_between_the_check_and_the_reading(src, monkeypatch):  # noqa: F811
    """The other computer can confirm changes at any moment, also after the first check."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    s, before = src.lake.settings, lakehouse.versions(src.lake.settings)
    src.sql("DELETE FROM t WHERE id < 20")
    read = postgres.read_round

    def after_the_other_one(conn, slot, publication, upto, *limit):
        """The slot moves just before it is read."""
        with postgres.connect(s) as other:
            postgres.confirm(other, slot, postgres.current_position(other)[0])
        src.sql("INSERT INTO t VALUES (9000, 'later', 1)")
        return read(conn, slot, publication, postgres.current_position(conn)[0], *limit)

    with monkeypatch.context() as m:
        m.setattr(postgres, "read_round", after_the_other_one)
        with pytest.raises(UsedElsewhere, match=STOPPED):
            src.cdc.run_once()
    assert lakehouse.versions(s) == before
    src.cdc.drop(force=True)


@pytest.mark.parametrize("moved", [False, True])
@pytest.mark.parametrize("nth", [1, 2, 4])
def test_a_crash_while_confirming_is_no_other_copy(src, monkeypatch, moved, nth):  # noqa: F811
    """The slot may have moved or not when the process dies, in the first round, a later one, or at the end."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    monkeypatch.setattr(postgres.read_round, "__defaults__", (50,))
    src.sql(*[f"UPDATE t SET n = {i} WHERE id % 97 = {i}" for i in range(3)])
    confirm, calls = postgres.confirm, []

    def die(*a):
        """The nth time, the process ends just before or just after the slot moves."""
        calls.append(a)
        if len(calls) < nth or moved:
            confirm(*a)
        if len(calls) == nth:
            raise KeyboardInterrupt

    with monkeypatch.context() as m:
        m.setattr(postgres, "confirm", die)
        with pytest.raises(KeyboardInterrupt):
            src.cdc.run_once()
    src.sql("DELETE FROM t WHERE id < 20")
    src.check("t")


def test_a_crash_before_the_position_is_saved(src, monkeypatch):  # noqa: F811
    """The changes are in the table, but neither the plan nor the slot has moved."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    src.sql("DELETE FROM t WHERE id < 20")
    with monkeypatch.context() as m:
        m.setattr(CDC, "_confirm", lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
        with pytest.raises(KeyboardInterrupt):
            src.cdc.run_once()
    assert iceberg.position(src.lake.settings, "t") > state.load(src.lake.settings.warehouse).position
    src.check("t")


def test_the_reason_is_an_ordinary_replication_error():
    """So the schedule ends with it instead of trying again for ever."""
    assert issubclass(UsedElsewhere, CDCError)
