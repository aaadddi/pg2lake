"""An older copy of a project folder, such as a backup or the one left on another computer. It shares the replication slot
with the newest one, so what that has confirmed can't be read here any more: replication must stop, not go on without it."""

import shutil

import pytest
from test_app_cdc import app, click
from test_cdc_postgres import FILL, S3, SIMPLE, pytestmark, src  # noqa: F401  (src is a fixture)

import pg2lake
from pg2lake.cdc import CDC, CDCError, iceberg, state
from pg2lake.cdc.main import UsedElsewhere
from pg2lake.cli.main import main
from pg2lake.copies import lakehouse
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
def test_it_stops_and_writes_nothing(src, older):  # noqa: F811
    s = src.lake.settings
    before, plan = lakehouse.versions(s), state.load(s.warehouse).position
    src.sql("INSERT INTO t VALUES (9000, 'later', 1)")
    for action in (src.cdc.run_once, src.cdc.run_once, src.cdc.snapshot, src.cdc.pending):
        with pytest.raises(UsedElsewhere, match=STOPPED):
            action()
    assert lakehouse.versions(s) == before and state.load(s.warehouse).position == plan
    assert [r["status"] for r in src.lake.verify("t", engines="duckdb")] == ["failed"]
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
    with pytest.raises(UsedElsewhere, match="cdc drop --force"):
        src.cdc.drop()
    assert src.slots() == 1 and state.load(s.warehouse)
    where = ["--url", s.dsn, "--schema", s.schema, "--home", str(s.home)]
    with pytest.raises(SystemExit) as ended:
        main(["cdc", "status", *where])
    assert ended.value.code == 1 and "another copy of this project" in capsys.readouterr().out
    main(["cdc", "drop", "--force", *where])
    assert src.slots() == 0 and state.load(s.warehouse) is None
    src.cdc.init(["t"], replace=True)
    src.check("t")


@on_disk
def test_removing_it_in_the_interface(src, older, press):  # noqa: F811
    at = app(src.lake.settings)
    press(at)                                                  # open it from the list
    at.checkbox[0].check().run()
    click(at, "Stop replicating")
    assert src.slots() == 1 and any("Another copy" in w.value for w in at.warning)
    assert next(b for b in at.button if b.label == "Stop replicating").disabled
    next(c for c in at.checkbox if "no longer exists" in c.label).check().run()
    click(at, "Stop replicating")
    assert src.slots() == 0 and state.load(src.lake.settings.warehouse) is None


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
