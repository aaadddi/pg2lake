"""A full disk doesn't end replication: it cleans up first, and goes on by itself as soon as there is room (issue 81).

Needs a Postgres, see test_cdc_postgres.py. The same for MySQL is in test_mysql_cdc.py.
"""

import errno
import threading
import time

import pytest
from small_disk import SmallDisk
from test_cdc_postgres import FILL, S3, SIMPLE, pytestmark, src  # noqa: F401

from pg2lake.cdc import change_log, history, iceberg, state
from pg2lake.cdc.destination import staging_folder
from pg2lake.cdc.main import DiskFull, NeedsNewCopy
from pg2lake.storage import disk_space

local = pytest.mark.skipif(bool(S3), reason="the tables are in S3, so they can't fill this disk")
NO_KEY = "CREATE TABLE t (id int, v text, n numeric(12, 2))"


def until(condition, seconds=20):
    """Wait for it. Not the one of MySQL's tests: those need its packages."""
    ends = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < ends, "it didn't happen in time"
        time.sleep(0.05)


def files(src):  # noqa: F811
    """The data files of t on disk."""
    return set((src.lake.settings.warehouse / src.schema / "t" / "data").rglob("*.parquet"))


def no_room(*_args, **_options):
    """What writing does on a full disk."""
    raise OSError(errno.ENOSPC, "No space left on device")


def fill(src, disk):  # noqa: F811
    """Replace all rows of t until the disk is full. Returns how many runs worked."""
    disk.leave(disk_space.KEEP_FREE + 4_000_000)
    for n in range(100):
        src.sql("UPDATE t SET v = md5(random()::text), n = n + 1")
        try:
            src.cdc.run_once()
        except DiskFull as error:
            assert "cdc set --retention" in str(error) and "must stay free" in state.load(src.lake.settings.warehouse).last_error["message"]
            return n
    raise AssertionError("it never got full")


@local
@pytest.mark.parametrize("create", [SIMPLE, NO_KEY], ids=["key", "no key"])
def test_expired_versions_make_room(src, tmp_path, monkeypatch, create):  # noqa: F811
    """A run deletes them before it needs the room. What a manual snapshot keeps stays."""
    disk = SmallDisk(tmp_path, monkeypatch)
    src.sql(create, FILL)
    src.cdc.init(["t"])
    kept = src.cdc.snapshot("keep").tables["t"].version
    assert fill(src, disk) >= 2
    with pytest.raises(DiskFull):                     # nothing is old enough yet
        src.cdc.run_once()
    assert disk.usage(tmp_path).free > disk_space.KEEP_FREE - 100_000          # it stopped before, not after
    src.cdc.configure(retention_s=0)
    src.check("t")
    assert state.load(src.lake.settings.warehouse).last_error is None
    assert kept in {s.snapshot_id for s in iceberg.get_catalog(src.lake.settings).load_table((src.schema, "t")).metadata.snapshots}


@local
def test_the_schedule_goes_on_by_itself(src, tmp_path, monkeypatch):  # noqa: F811
    """It tries again and again, and nobody has to start it once there is room."""
    disk, results = SmallDisk(tmp_path, monkeypatch), []
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], every_s=0.3)
    thread = threading.Thread(target=src.cdc.start, args=(results.append,), daemon=True)
    thread.start()
    try:
        until(lambda: results)
        disk.leave(1000)
        src.sql("UPDATE t SET n = n + 1")
        until(lambda: sum(isinstance(r, DiskFull) for r in results) >= 2)
        assert state.runner_active(src.lake.settings.warehouse)
        disk.size = 1 << 40
        until(lambda: isinstance(results[-1], dict))
    finally:
        src.cdc.stop(), thread.join(30)
    assert not thread.is_alive()
    src.same("t")


@local
@pytest.mark.parametrize("create", [SIMPLE, NO_KEY], ids=["key", "no key"])
def test_failed_runs_leave_no_files(src, monkeypatch, create):  # noqa: F811
    """The disk is full after the first of two data files: each try would leave one more."""
    src.sql(create, FILL)
    src.cdc.init(["t"])
    src.sql("UPDATE t SET n = n + 1 WHERE id < 100")
    before, write, calls = files(src), iceberg._write_files, []

    def second_fails(*args):
        """Every second call."""
        calls.append(1)
        return write(*args) if len(calls) % 2 else no_room()
    with monkeypatch.context() as patch:
        patch.setattr(iceberg, "_write_files", second_fails)
        for _ in range(3):
            with pytest.raises(DiskFull):
                src.cdc.run_once()
    assert len(calls) == 6 and files(src) == before
    src.check("t")


@local
def test_leftovers_are_deleted_when_room_is_short(src, tmp_path, monkeypatch):  # noqa: F811
    """Files of a run that was killed, although no version has expired."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    left = next(iter(files(src))).with_name("killed.parquet")
    left.write_bytes(b"x" * 1000)
    src.cdc.run_once()
    assert left.exists()
    disk = SmallDisk(tmp_path, monkeypatch)
    disk.leave(disk_space.KEEP_FREE - 1)
    src.cdc.run_once()                                # nothing to write, so it works
    assert not left.exists()
    disk.size = 1 << 40
    src.same("t")


@local
def test_leftovers_are_deleted_after_a_run_without_room(src, tmp_path, monkeypatch):  # noqa: F811
    """More is free than what has to stay free, but not enough for the run. The next one deletes what a killed run left, and fits."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    left = next(iter(files(src))).with_name("killed.parquet")
    left.write_bytes(b"x" * 5_000_000)
    disk = SmallDisk(tmp_path, monkeypatch)
    disk.leave(disk_space.KEEP_FREE + 50_000)
    src.sql("UPDATE t SET n = n + 1")
    with pytest.raises(DiskFull, match="are needed"):
        src.cdc.run_once()
    assert left.exists()
    src.cdc.run_once()
    assert not left.exists() and state.load(src.lake.settings.warehouse).last_error is None
    disk.size = 1 << 40
    src.same("t")


@local
def test_a_table_without_room_does_not_stop_the_others(src, monkeypatch):  # noqa: F811
    """Expiring versions writes a little. Where that fails, the rest is still cleaned up, and the run says that the disk is full."""
    src.sql(SIMPLE, FILL, "CREATE TABLE u (id int PRIMARY KEY)", "INSERT INTO u VALUES (1)")
    src.cdc.init(["t", "u"])
    src.cdc.run_once()
    settings, tidy, tidied, forgotten = src.lake.settings, iceberg.tidy, [], []
    left = settings.warehouse / src.schema / "u" / "data" / "killed.parquet"
    left.write_bytes(b"x")
    unapplied = change_log.folder(settings, "t") / f"{10**6}-{2**60}.parquet"          # of a run that was killed before its commit
    unapplied.parent.mkdir(parents=True, exist_ok=True)
    unapplied.write_bytes(b"x")
    staged = staging_folder(settings, settings.warehouse, "t") / "data_0.parquet"       # of a table that was being copied again
    staged.parent.mkdir(parents=True, exist_ok=True)
    staged.write_bytes(b"x")
    plan = state.load(settings.warehouse)
    plan.last_error = {"at": 0, "message": "the disk was full", "no_room": True}
    state.save(settings.warehouse, plan)
    monkeypatch.setattr(iceberg, "tidy", lambda s, table, kept: no_room() if table == "t" else tidied.append(table) or tidy(s, table, kept))
    monkeypatch.setattr(change_log, "delete_before", lambda *_: forgotten.append(True))
    with pytest.raises(DiskFull):
        src.cdc.run_once()
    assert not left.exists() and not unapplied.exists() and not staged.exists() and tidied == ["u"] and forgotten
    monkeypatch.undo()
    src.check("t", "u")


@local
def test_a_table_that_is_no_longer_ours_is_left_alone(src):  # noqa: F811
    """Something else took it over, so its old versions aren't ours to delete either."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    src.sql("UPDATE t SET n = n + 1")
    src.cdc.run_once()
    src.cdc.configure(retention_s=0)
    iceberg.release(src.lake.settings, "t")
    before = files(src)
    with pytest.raises(NeedsNewCopy):
        src.cdc.run_once()
    assert files(src) == before and len(before) > 1


def test_merging_the_change_log_can_wait(src, monkeypatch):  # noqa: F811
    """Everything is applied already, so the run worked, and what has expired is deleted all the same."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], history_s=0)
    monkeypatch.setattr(change_log, "merge_small_files", no_room)
    for _ in range(3):
        src.sql("UPDATE t SET n = n + 1 WHERE id = 1")
        src.cdc.run_once()
    assert state.load(src.lake.settings.warehouse).last_error is None
    assert len(history.change_files(src.lake.settings.warehouse, "t")) <= 1
    src.same("t")


def test_the_error_is_shown_even_if_it_cannot_be_saved(src, monkeypatch):  # noqa: F811
    """The saving fails as well on a full disk, with a message that says less."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    src.sql("UPDATE t SET n = n + 1 WHERE id = 1")
    with monkeypatch.context() as patch:
        patch.setattr(iceberg, "apply", no_room)
        patch.setattr(state, "save", lambda *_: (_ for _ in ()).throw(state.sqlite3.OperationalError("unable to open database file")))
        with pytest.raises(DiskFull, match="The disk is full"):
            src.cdc.run_once()
    src.check("t")


def test_a_first_copy_without_room(src, tmp_path, monkeypatch):  # noqa: F811
    """It doesn't begin, and nothing is left in Postgres or here."""
    disk = SmallDisk(tmp_path, monkeypatch)
    disk.leave(disk_space.KEEP_FREE - 1)
    src.sql(SIMPLE, FILL)
    with pytest.raises(DiskFull, match="must stay free"):
        src.cdc.init(["t"])
    assert src.slots() == 0 and state.load(src.lake.settings.warehouse) is None
    disk.size = 1 << 40
    src.cdc.init(["t"])
    src.same("t")
