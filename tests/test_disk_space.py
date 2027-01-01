"""Recognising a full disk, whoever says so, and keeping some of it free (storage/disk_space.py)."""

import errno
import os
import sqlite3

import duckdb
import psycopg
import pytest
from small_disk import SmallDisk
from sqlalchemy.exc import OperationalError

from pg2lake.cdc import state
from pg2lake.storage import disk_space
from pg2lake.storage.disk_space import KEEP_FREE, NoRoom


def raised(function) -> Exception:
    """The error that it ends with."""
    with pytest.raises(Exception) as caught:
        function()
    return caught.value


def full_sqlite() -> Exception:
    """SQLite's own error when a database can't grow."""
    con = sqlite3.connect(":memory:")
    con.execute("PRAGMA max_page_count = 2"), con.execute("CREATE TABLE t (v)")
    return raised(lambda: con.execute("INSERT INTO t VALUES (zeroblob(100000))"))


def caused(error: Exception, cause: Exception) -> Exception:
    """`error`, raised because of `cause`."""
    error.__cause__ = cause
    return error


WROTE = 'IO Error: Could not write file "/x/a.parquet": '
OPENED = 'IO Error: Cannot open file "/x/a.parquet": '


@pytest.mark.parametrize("error", [
    OSError(28, "Error writing bytes to file"), full_sqlite(), caused(OperationalError("UPDATE", {}, None), full_sqlite()),
    duckdb.IOException(WROTE + os.strerror(errno.ENOSPC)), duckdb.IOException(WROTE + os.strerror(errno.EDQUOT)),
    duckdb.IOException(OPENED + os.strerror(errno.ENOSPC)),
    caused(RuntimeError("x"), OSError(28, "No space left on device")), NoRoom("no room")],
    ids=["a file", "SQLite", "the catalog", "DuckDB", "a quota", "no new file", "a cause", "our own check"])
def test_a_full_disk_is_recognised(error, tmp_path):
    """In the words of every library that writes."""
    assert disk_space.explain(error, tmp_path)


@pytest.mark.parametrize("error", [
    OSError(13, "Permission denied"), ValueError("The disk is full"), sqlite3.OperationalError("no such table: t"),
    duckdb.IOException(WROTE + os.strerror(errno.EIO)), duckdb.IOException(OPENED + os.strerror(errno.ENOENT)),
    psycopg.errors.DiskFull('could not extend file "base/1": No space left on device'),
    duckdb.IOException('IO Error: Failed to execute query: ERROR: could not extend file "base/1": No space left on device')],
    ids=["rights", "a text", "SQLite", "a broken disk", "a missing file", "Postgres's disk", "Postgres's disk, through DuckDB"])
def test_other_errors_are_not_taken_for_it(error, tmp_path):
    """Above all not the disk of the database server, which pg2lake can't help with."""
    assert disk_space.explain(error, tmp_path) is None


def test_sqlite_without_room_for_a_journal(tmp_path, monkeypatch):
    """It only says that it can't open the database, so the disk decides."""
    error = raised(lambda: sqlite3.connect(tmp_path / "missing" / "x.db"))
    disk = SmallDisk(tmp_path, monkeypatch)
    assert disk_space.explain(error, tmp_path) is None
    disk.leave(0)
    assert disk_space.explain(error, tmp_path) == "The disk is full"


def test_what_has_to_stay_free(tmp_path, monkeypatch):
    """Folders on the same disk share its room, and needn't exist."""
    disk, a, b = SmallDisk(tmp_path, monkeypatch), tmp_path / "a" / "b", tmp_path / "c"
    disk.leave(KEEP_FREE + 1000)
    disk_space.check({a: 500, b: 500})
    with pytest.raises(NoRoom, match="about 1001 B are needed and 100.0 MB must stay free"):
        disk_space.check({a: 500, b: 501})
    assert not disk_space.short(a)
    disk.leave(KEEP_FREE - 1)
    with pytest.raises(NoRoom, match="are free, 100.0 MB must stay free"):
        disk_space.check({a: 0})
    assert disk_space.short(a)


@pytest.mark.skipif(os.name != "posix" or os.geteuid() == 0, reason="needs a folder without the right to write")
def test_a_lock_needs_no_room(tmp_path):
    """On a full disk nothing can be created, as in this folder. That isn't another process that holds the lock."""
    path = tmp_path / "x.lock"
    with state.exclusive(path, "busy"):
        pass
    tmp_path.chmod(0o500)
    try:
        with state.exclusive(path, "busy"):
            assert state.is_held(path)
            with pytest.raises(state.Busy):
                state.exclusive(path, "busy").__enter__()
        assert not state.is_held(path)
    finally:
        tmp_path.chmod(0o700)


def test_an_error_that_is_not_a_lock(tmp_path):
    """It is told as what it is."""
    (tmp_path / "x.lock").write_text("this is no database, but it is long enough to look like a wrong one" * 20)
    with pytest.raises(sqlite3.DatabaseError, match="not a database"), state.exclusive(tmp_path / "x.lock", "busy"):
        pass
