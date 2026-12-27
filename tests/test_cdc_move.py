"""Moving a replication to another folder, against a real Postgres (see test_cdc_postgres.py) and, for the directions with
S3 in them, the S3 server of test_s3.py."""

import threading
import time

import pytest
from test_app_cdc import click, live
from test_app_history import open_page, text_of
from test_cdc_postgres import FILL, SIMPLE, URL, src  # noqa: F401  (src is a fixture)

from pg2lake.cdc import CDCError, background, history, move, move_record, state, versions
from pg2lake.cdc.main import S3Unavailable
from pg2lake.cli.main import main
from pg2lake.copies import lakehouse
from pg2lake.storage import iceberg_files, s3

from s3_server import URL as S3_URL
from s3_server import s3_folder

KEYLESS = ("CREATE TABLE k (a int, v text)", "INSERT INTO k SELECT i % 9, 'x' FROM generate_series(1, 500) i")


@pytest.fixture
def places(src, tmp_path, monkeypatch):  # noqa: F811
    """Gives a new folder: places("local") or places("s3")."""
    def new(kind):
        if kind == "local":
            return str(tmp_path / f"disk {time.monotonic_ns()}")
        if not S3_URL:
            pytest.skip("set PG2LAKE_TEST_S3")
        return s3_folder(monkeypatch)
    return new


def folders(src):  # noqa: F811
    """{table: the folder it is in now}."""
    return {t: iceberg_files.plain(p).rpartition("/metadata/")[0] for t, p in lakehouse.versions(src.cdc.settings)}


def files(folder):
    """Every file below a folder."""
    return set(iceberg_files.listing(folder))


def change(src, n):  # noqa: F811
    """Some of every kind of change, different for every n."""
    src.sql(f"UPDATE t SET v = 'moved {n}' WHERE id % 1000 = {n}", f"DELETE FROM t WHERE id = {100 + n}",
            f"INSERT INTO t VALUES ({9000 + n}, 'new', 1)", f"UPDATE k SET v = 'y{n}' WHERE a = {n % 9}", "DELETE FROM k WHERE a = 8")


@live
@pytest.mark.parametrize("delete_old", [False, True])
@pytest.mark.parametrize("start, end", [("local", "local"), ("local", "s3"), ("s3", "s3"), ("s3", "local")])
def test_every_direction_while_tables_change(src, places, start, end, delete_old):  # noqa: F811
    old, new = places(start), places(end)
    src.sql(SIMPLE, FILL, *KEYLESS)
    src.cdc.init(["t", "k"], folder=old, every_s=7, target_file_size="8KB")
    before, seen = src.cdc.status(), []

    def meanwhile(m):
        """The application goes on, and so does the replication."""
        seen.append((m.copied_files, m.files))
        if len(seen) in (2, 3):
            change(src, len(seen))
            src.cdc.run_once()

    done = src.cdc.move(new + "/", delete_old=delete_old, on_progress=meanwhile)
    assert len(seen) > 3 and (done.step, done.copied_files, done.leftovers) == ("done", done.files, [])
    now = src.cdc.status()
    assert (now["folder"], now["destination"], now["move"]) == (new, end, None)
    assert now["every_s"] == (7 if start == end else {"s3": 300, "local": 60}[end])
    assert now["slot"] == before["slot"] and src.slots() == 1
    assert folders(src) == {t: f"{new}/{src.schema}/{t}" for t in ("t", "k")}
    assert bool(files(old)) != delete_old
    # Only files the tables use are there: those that were replaced during the move are not.
    for t in ("t", "k"):
        tbl = lakehouse.get_catalog(src.cdc.settings).load_table((src.schema, t))
        assert files(f"{new}/{src.schema}/{t}/data") == {iceberg_files.plain(x.file.file_path) for x in tbl.scan().plan_files()}
    src.same("t", "k", engines=["duckdb", "clickhouse"] if end == "local" else "duckdb")
    change(src, 5)
    assert src.cdc.run_once()["tables"]["t"]["changes"] == 7                # it goes on where it was: nothing twice
    src.same("t", "k")


@live
def test_there_and_back_again(src, places):  # noqa: F811
    first = places("local")
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=first)
    src.cdc.move(places("local"))
    with pytest.raises(ValueError, match="already has files"):
        src.cdc.move(first)                                                  # the old files are still there
    src.cdc.move(str(src.cdc.settings.warehouse), delete_old=True)
    src.check("t")
    src.cdc.drop()
    assert src.slots() == 0


@live
def test_which_snapshots_can_be_opened(src, places, press):  # noqa: F811
    s = src.lake.settings
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], retention_s=0)
    kept = src.cdc.snapshot("early")
    src.sql("DELETE FROM t WHERE id = 1")
    latest = src.cdc.snapshot("late")
    src.cdc.move(places("local"))
    early, late = (history.snapshot(s.warehouse, x.id).tables["t"] for x in (kept, latest))
    assert early.moved == history.LEFT and early.version not in versions.available(s, "t")
    assert not late.moved and versions.read(s, "t", late.version, 9999).num_rows == 4999
    src.sql("DELETE FROM t WHERE id = 2")
    src.check("t")
    assert versions.read(s, "t", late.version, 9999).num_rows == 4999        # still protected from the retention
    at = open_page(s, "snapshots")
    press(at, 2)
    assert "early" in text_of(at) and "data not moved" in text_of(at)
    at.toggle[0].set_value(True).run()
    assert "stayed in the old folder when the replication moved" in text_of(at) and not at.exception
    src.cdc.delete_snapshot(kept.id), src.cdc.delete_snapshot(latest.id)
    src.cdc.move(places("local"), delete_old=True)
    assert history.snapshots(s.warehouse)[-1].tables["t"].moved == history.LEFT


STEPS = {"copying": (move, "copy_files"), "describing": (move, "_describe_table"), "counting": (move, "_count_rows"),
         "switching": (move, "_switch"), "finishing": (move, "_finish"), "snapshots": (history, "after_move")}


@live
@pytest.mark.parametrize("killed", [False, True])
@pytest.mark.parametrize("step", STEPS)
@pytest.mark.parametrize("end", ["local", "s3"])
def test_stopped_at_every_step(src, places, monkeypatch, step, killed, end):  # noqa: F811
    """`killed`: the process is gone, so nothing is cleaned up until the next run."""
    old, new = places("local"), places(end)
    src.sql(SIMPLE, FILL, *KEYLESS)
    src.cdc.init(["t", "k"], folder=old)
    module, name = STEPS[step]
    real, calls = getattr(module, name), []

    def fail(*a, **k):
        calls.append(1)
        if len(calls) == (2 if step in ("copying", "describing", "counting") else 1):       # the first table worked
            raise RuntimeError("crash")
        return real(*a, **k)

    with monkeypatch.context() as patch:
        patch.setattr(module, name, fail)
        if killed:
            patch.setattr(move, "_settle_after", lambda *_: None)
        with pytest.raises(RuntimeError, match="crash"):
            src.cdc.move(new, delete_old=True)
    assert not move_record.active(src.cdc.settings.warehouse)
    change(src, 1)
    src.check("t", "k")
    m, switched = move_record.load(src.cdc.settings.warehouse), step in ("finishing", "snapshots")
    assert src.cdc.status()["folder"] == (new if switched else old) and not m.unfinished and not m.leftovers
    assert m.step == ("done" if switched else "failed") and bool(m.message) != switched
    assert files(old if switched else new) == set()
    if not switched:
        src.cdc.move(new)                                                    # trying again works
        src.check("t", "k")


@live
@pytest.mark.parametrize("call", [1, 3, 6, 10, 15, 20, 25, 30, 35, 40])
def test_s3_lost_at_any_point(src, places, monkeypatch, call):  # noqa: F811
    old, new = places("s3"), places("s3")
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=old)
    real, used = s3.filesystem, []

    def filesystem(place):
        used.append(place)
        if len(used) >= call:
            raise OSError("When doing it: AWS Error NETWORK_CONNECTION during PutObject operation: gone")
        return real(place)

    with monkeypatch.context() as patch:
        patch.setattr(s3, "filesystem", filesystem)
        try:
            src.cdc.move(new, delete_old=True)
        except S3Unavailable:
            pass
    m = move_record.load(src.cdc.settings.warehouse)
    if m and m.leftovers:                                                    # deleted by a later run, not by every one
        src.cdc.run_once()
        assert move_record.load(src.cdc.settings.warehouse).leftovers
        m.tried_at = 0
        move_record.save(src.cdc.settings.warehouse, m)
    change_one = "UPDATE t SET v = 'x' WHERE id = 1"
    src.sql(change_one)
    src.check("t")
    at = src.cdc.status()["folder"]
    assert at in (old, new) and files(old if at == new else new) == set()


@live
def test_cancel(src, places):  # noqa: F811
    new = places("local")
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], target_file_size="8KB")
    before = folders(src)
    with pytest.raises(CDCError, match="was cancelled"):
        src.cdc.move(new, on_progress=lambda m: move_record.request_cancel(src.cdc.settings.warehouse))
    m = move_record.load(src.cdc.settings.warehouse)
    assert m.step == "cancelled" and files(new) == set() and folders(src) == before
    src.check("t")
    src.cdc.move(new)                                                        # an old request doesn't cancel this one
    src.check("t")


@live
def test_old_files_wait_for_whoever_reads_them(src, places):  # noqa: F811
    old = places("local")
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=old)
    w = src.cdc.settings.warehouse
    with state.reading(w):
        assert src.cdc.move(places("local"), delete_old=True).leftovers and files(old)
        src.cdc.run_once()
        assert files(old)
    src.cdc.run_once()
    assert not files(old) and not move_record.load(w).leftovers


@live
def test_where_it_cannot_go(src, places, tmp_path, monkeypatch):  # noqa: F811
    with pytest.raises(CDCError, match="no replication to move"):
        src.cdc.move(places("local"))
    old = places("local")
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=old)
    for folder, why in ((old, "already"), (old + "/", "already"), ("", "Say where"), ("relative", "full path"),
                        (f"{old}/{src.schema}/t/data", "managed by pg2lake")):
        with pytest.raises(ValueError, match=why):
            src.cdc.move(folder)
        with pytest.raises(ValueError, match=why):
            src.cdc.move_preview(folder)
    new = tmp_path / "full"
    (new / src.schema / "t").mkdir(parents=True), (new / src.schema / "t" / "mine.txt").write_text("x")
    with pytest.raises(ValueError, match="already has files"):
        src.cdc.move(str(new))
    with pytest.raises(ValueError, match="interval must be above 0"):
        src.cdc.move(places("local"), every_s=0)
    monkeypatch.setattr("shutil.disk_usage", lambda _: type("Disk", (), {"free": 10}))
    with pytest.raises(ValueError, match="isn't enough room"):
        src.cdc.move(places("local"))
    assert move_record.load(src.cdc.settings.warehouse) is None and (new / src.schema / "t" / "mine.txt").exists()
    src.check("t")


@live
def test_an_empty_table_and_one_of_several(src, places):  # noqa: F811
    src.sql(SIMPLE, "CREATE TABLE e (id int PRIMARY KEY)", "INSERT INTO e VALUES (7)")
    src.cdc.init(["t"])
    other = src.lake.cdc("other")
    other.init(["t", "e"])
    new = places("local")
    other.move(new)
    assert src.cdc.status()["folder"] != other.status()["folder"] == new
    src.sql("INSERT INTO t VALUES (1, 'x', 1)", "UPDATE e SET id = 1")
    src.same("t", "e")
    src.sql("TRUNCATE t, e")
    src.check("t", "e")
    other.run_once()
    other.move(places("local"), delete_old=True)                             # no rows, after there were some
    empty = lakehouse.get_catalog(other.settings).load_table((src.schema, "e"))
    assert list(move._files(empty)) == ["data/empty.parquet"]
    src.same("t", "e")
    src.sql("INSERT INTO t VALUES (2, 'y', 2)", "INSERT INTO e VALUES (3)")
    src.same("t", "e")
    new = other.status()["folder"]
    with pytest.raises(ValueError, match="copy that the replication other made|managed by pg2lake"):
        src.cdc.move(new)


@live
def test_a_running_schedule_goes_on(src, places):  # noqa: F811
    """The schedule and the move are processes of their own, as the interface starts them."""
    s = src.cdc.settings
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], every_s=0.3)
    background.start(s)
    try:
        ids = iter(range(10_000, 99_999))
        writing = threading.Event()

        def write():
            import psycopg

            with psycopg.connect(URL, autocommit=True) as con:
                while not writing.is_set():
                    con.execute(f"INSERT INTO {src.schema}.t VALUES ({next(ids)}, 'during', 1)")

        writer = threading.Thread(target=write)
        writer.start()
        new = places("local")
        background.start_move(s, new, 0.3, True)
        deadline = time.monotonic() + 60
        while move_record.load(s.warehouse).unfinished and time.monotonic() < deadline:
            time.sleep(0.1)
        writing.set(), writer.join()
        m = move_record.load(s.warehouse)
        assert m.step == "done", m.message
        src.sql("UPDATE t SET v = 'after' WHERE id = 1")
        while src.lake.sql("SELECT v FROM t WHERE id = 1", "iceberg") != [{"v": "after"}] and time.monotonic() < deadline:
            time.sleep(0.2)
        assert state.runner_active(s.warehouse) and src.cdc.status()["folder"] == new
        with pytest.raises(RuntimeError, match="already"):
            background.start_move(s, new, 0.3, False)
        if S3_URL:                                                           # started again, for the S3 login
            began = (s.warehouse / state.ORIGIN_FILE).stat().st_mtime
            src.cdc.move(places("s3"), every_s=1)
            assert state.runner_active(s.warehouse) and (s.warehouse / state.ORIGIN_FILE).stat().st_mtime > began
    finally:
        background.stop(s)
    src.same("t")


@live
def test_command_line(src, places, capsys):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    old, new = src.cdc.status()["folder"], places("local")
    run = lambda *a: main(["cdc", *a, "--url", URL, "--schema", src.schema, "--home", str(src.lake.settings.home)])  # noqa: E731
    run("move", "--folder", new, "--dry-run")
    said = capsys.readouterr().out
    assert f"From {old} to {new}: 1 file" in said and "Nothing was changed" in said and not files(new)
    run("move", "--folder", new, "--every", "2m")
    said = capsys.readouterr().out
    assert f"moved to {new}" in said and "every 2 minutes" in said and f"still in {old}" in said
    with pytest.raises(SystemExit):
        run("move")
    assert "Say where to move" in capsys.readouterr().err
    run("status")
    assert f"in {new}, every 120 s" in capsys.readouterr().out
    src.check("t")


def open_section(at):
    """Open "Change destination" on a replication's page."""
    at.session_state["cdc_move_section"] = True
    at.run()
    assert not at.exception, at.exception


def until_moved(at, settings):
    """Wait for the move's process, then draw the page again."""
    deadline = time.monotonic() + 60
    while move_record.active(settings.warehouse) and time.monotonic() < deadline:
        time.sleep(0.1)
    at.run()
    assert not at.exception, at.exception


@live
def test_on_the_page(src, places, press):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=places("local"))
    s, old = src.cdc.settings, src.cdc.status()["folder"]
    at = open_page(s, "replication")
    press(at)
    assert not [b for b in at.button if b.label == "Move"]
    open_section(at)
    assert f"`{old}`" in text_of(at) and not [b for b in at.button if b.label == "Move"]        # nothing chosen yet
    typed = next(t for t in at.text_input if t.label == "Folder")
    typed.input("somewhere").run()
    assert "Use a full path" in at.error[0].value
    new = places("local")
    next(t for t in at.text_input if t.label == "Folder").input(new).run()
    said = text_of(at)
    assert "1 file, " in said and "Rows of earlier snapshots don't move" in said and not at.error
    click(at, "Move")
    until_moved(at, s)
    assert f"Moved to `{new}`" in at.success[0].value and f"still in `{old}`" in at.success[0].value
    click(at, "Close this message")
    assert not at.success
    src.check("t")
    if S3_URL:
        there = places("s3")
        open_section(at)
        next(r for r in at.radio if r.label == "New destination").set_value("s3").run()
        assert at.selectbox(key="cdc_move_every_s3").value == 300
        next(t for t in at.text_input if t.label == "Folder in S3").input(there.removeprefix("s3://")).run()
        next(c for c in at.checkbox if c.label.startswith("Delete the old files")).check().run()
        click(at, "Move")
        until_moved(at, s)
        assert f"Moved to `{there}`" in at.success[0].value and "old files were deleted" in at.success[0].value
        assert not files(new) and src.cdc.status()["every_s"] == 300
        src.check("t")


@live
def test_progress_failure_and_interruption_on_the_page(src, places, press):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    s = src.cdc.settings
    m = move_record.Move(str(s.warehouse), "/there", 60, files=7, copied_files=4, bytes=180 << 20, copied_bytes=96 << 20)
    move_record.save(s.warehouse, m)
    with move_record.mover(s.warehouse):
        at = open_page(s, "replication")
        press(at)
        assert "`/there`" in text_of(at) and not at.exception
        assert src.cdc.status()["move"]["copied_files"] == 4
        assert any(b.label == "Start the schedule" for b in at.button)
        click(at, "Cancel")
        assert move_record.cancel_requested(s.warehouse) and "Cancelling" in text_of(at)
        m.step = move_record.DONE
        move_record.save(s.warehouse, m)
        at.run()
        assert "Finishing" in text_of(at) and not any(b.label in ("Start the schedule", "Cancel") for b in at.button)
        m.step = move_record.COPYING
        move_record.save(s.warehouse, m)
    at.run()
    assert "was interrupted" in at.warning[0].value
    src.cdc.run_once()                                                       # what the page promises
    at.run()
    assert "failed: The move was interrupted" in at.error[0].value and not at.exception
    src.check("t")
