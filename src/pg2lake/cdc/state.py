"""The saved plan of a replication, and its locks: one writer and one runner at a time. Each replication has a folder of its
own (connection/workspaces.py), and `warehouse` is always that folder."""

import json
import os
import sqlite3
import time
import uuid
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field, fields
from pathlib import Path

SCHEMA = "CREATE TABLE IF NOT EXISTS cdc (id INTEGER PRIMARY KEY CHECK (id = 1), body TEXT NOT NULL)"


STOP_FILE = "cdc-stop"
RUNNING_FILE = "cdc-running"                 # there from when `cdc run` starts to repeat until someone stops it or an error ends it
ORIGIN_FILE = "cdc-runner-origin"            # what ORIGIN_VARIABLE was in the process that repeats `cdc run`
ORIGIN_VARIABLE = "PG2LAKE_RUN_ORIGIN"       # set by background.py for the processes it starts


class Busy(ValueError):
    """Another process holds the lock."""


class Newer(ValueError):
    """The plan was saved by a newer version of pg2lake. This one can show it, but not go on with it: it would do so without what it
    doesn't know, and lose that when it saves."""


@dataclass
class Pipeline:
    """What is replicated, how, and how far it got.

    columns     table -> [(name, type id, type modifier)] at the first snapshot
    types       table -> [the source's type names], in the same order
    keys        table -> positions of the primary key columns; empty if complete rows are compared
    slot, publication           what was created in Postgres, except that
    published   the ids of the publication and of the tables in it at the first copy, to notice if either is changed or replaced. Empty in
                plans from before 2026-12-31, until their next run fills it in
    server, log_name            for MySQL: the server and the name of its binlog files, which positions belong to
    any_case    for MySQL: are names that differ only in upper and lower case the same table there?
    identities  table -> the REPLICA IDENTITY to put back, for Postgres tables where setup turned on FULL
    folder      where the tables are written; empty for the project's warehouse folder
    every_s      seconds between scheduled snapshots
    retention_s  how long past versions of the data can be opened
    history_s    how long snapshot records and the change log are kept
    log_limit    bytes the log may take on this computer, for a source whose log is saved here (MySQL)
    cascades    what can change rows without being logged, as the source's log module describes it (MySQL: foreign keys)
    out_of_date  table -> why its copy may be wrong until it is copied again (see out_of_date.py)
    copied_at   table -> when it was last copied again
    copy_again_s  the least time between two such copies of a table
    watch_sessions_s  seconds between two looks for sessions that hide their changes from the log (MySQL: sql_log_bin = 0)
    target_bytes  the size of the tables' files; 0 if it was set up before this was saved
    mark        what this plan's first copy writes into a table's folder before it touches anything there (destination.mark)
    state       "snapshot" while the first copy is being made, then "replicating". "snapshot" with a `reason` in last_error: all
                tables were being copied again, which isn't finished
    position    log position everything is applied up to. Saved before it is confirmed to the source, so the source is only
                ahead of it if another copy of this folder has read on
    last_error  why the latest run failed ({at, message}), with a `reason` if the tables have to be copied again and `no_room` if
                the disk was full; None after a run that worked
    """
    columns: dict[str, list]
    types: dict[str, list[str]]
    keys: dict[str, list[int]]
    slot: str = ""
    publication: str = ""
    published: dict = field(default_factory=dict)
    server: str = ""
    log_name: str = ""
    any_case: bool = True
    identities: dict[str, str] = field(default_factory=dict)
    format: str = "iceberg"
    destination: str = "local"
    folder: str = ""
    every_s: float = 60
    retention_s: float = 3600
    history_s: float = 30 * 86400
    log_limit: int = 2 << 30
    cascades: list[dict] = field(default_factory=list)
    out_of_date: dict[str, dict] = field(default_factory=dict)
    copied_at: dict[str, float] = field(default_factory=dict)
    copy_again_s: float = 3600
    watch_sessions_s: float = 1
    target_bytes: int = 0
    mark: str = field(default_factory=lambda: uuid.uuid4().hex)
    state: str = "snapshot"
    position: int = 0
    created_at: float = field(default_factory=time.time)
    last_run: dict | None = None
    last_error: dict | None = None
    unknown = ()                             # names in the saved plan that this version doesn't know. No type, so it isn't saved

    @property
    def ready_made(self) -> bool:
        """Did an administrator make the publication? pg2lake gives its own the name of the slot."""
        return self.publication != self.slot

    @property
    def tables(self) -> list[str]:
        """The replicated tables."""
        return list(self.columns)

    @property
    def needs_new_copy(self) -> str:
        """Why the tables have to be copied again, as far as it is saved; "" if they don't."""
        return (self.last_error or {}).get("reason", "")

    def is_behind(self, confirmed: int) -> bool:
        """Was the source told that everything up to `confirmed` is stored, although it isn't stored here? Then another copy of
        this folder has read on. A copy from just before the first position was saved has 0: it can't know, so it counts too."""
        return self.position < confirmed


def _connect(warehouse: Path) -> sqlite3.Connection:
    """The project database, with the table that holds the pipeline."""
    warehouse.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(warehouse / "pg2lake.db")
    con.execute(SCHEMA)
    return con


def load(warehouse: Path) -> Pipeline | None:
    """The saved pipeline, or None if CDC isn't set up. Creates nothing. What only a newer version knows is left out: see Newer."""
    if not (warehouse / "pg2lake.db").exists():
        return None
    with _connect(warehouse) as con:
        row = con.execute("SELECT body FROM cdc").fetchone()
    if not row:
        return None
    saved, known = json.loads(row[0]), {f.name for f in fields(Pipeline)}
    p = Pipeline(**{name: value for name, value in saved.items() if name in known})
    p.unknown = tuple(sorted(saved.keys() - known))
    return p


def refuse_newer(p: Pipeline | None) -> None:
    """Newer, if the plan has something that this version doesn't know."""
    if p and p.unknown:
        raise Newer("This replication was saved by a newer version of pg2lake, so this version can only show it. If pg2lake was updated, "
                    f"restart this process or page; otherwise update it. New in the saved settings: {', '.join(p.unknown)}")


def save(warehouse: Path, p: Pipeline) -> None:
    """Save the pipeline, replacing the previous state."""
    refuse_newer(p)
    with _connect(warehouse) as con:
        con.execute("INSERT OR REPLACE INTO cdc VALUES (1, ?)", (json.dumps(asdict(p)),))


def delete(warehouse: Path) -> None:
    """Forget the pipeline."""
    clear_running(warehouse)
    with _connect(warehouse) as con:
        con.execute("DELETE FROM cdc")


@contextmanager
def lock(warehouse: Path, wait_s: float = 0):
    """Only one process may change replicated tables. SQLite's own file lock, so it also works on
    Windows and is released if the process dies. Busy is raised if it isn't free within `wait_s`, and Newer if this version
    can't go on with the plan."""
    warehouse.mkdir(parents=True, exist_ok=True)
    with exclusive(warehouse / "cdc.lock", "Another pg2lake process is changing the replicated tables in "
                                            f"{warehouse}; try again when it has finished", wait_s):
        refuse_newer(load(warehouse))
        yield


def locked(warehouse: Path) -> bool:
    """Is a process changing the replicated tables right now?"""
    return is_held(warehouse / "cdc.lock")


@contextmanager
def setup_lock(project: Path):
    """Held while a replication changes which tables Postgres publishes and what it logs about them: replications of the same
    project can share a table. `project` is the project's warehouse folder."""
    with exclusive(project / "cdc-setup.lock", "Another replication is being set up or removed; try again in a moment", 30):
        yield


@contextmanager
def reading(warehouse: Path):
    """Held while versions of the replicated tables are read for long, so that clean-up leaves their files. Any number of
    processes can hold it at once. Take it with lock() held."""
    con = sqlite3.connect(warehouse / "cdc-reading.lock", timeout=5, isolation_level=None)
    try:
        con.execute("BEGIN")
        con.execute("SELECT * FROM sqlite_master").fetchall()       # a shared lock, until the transaction ends
        yield
    finally:
        con.close()


def being_read(warehouse: Path) -> bool:
    """Does any process hold reading()? With lock() held, none can start."""
    return is_held(warehouse / "cdc-reading.lock")


@contextmanager
def runner(warehouse: Path):
    """Held by `cdc run` for as long as it repeats, so there is one at a time and others can see it."""
    # A moment's wait, because runner_active() takes the lock for an instant.
    with exclusive(warehouse / "cdc-runner.lock", "`pg2lake cdc run` is already running for this replication", 2):
        (warehouse / ORIGIN_FILE).write_text(os.environ.get(ORIGIN_VARIABLE, ""))
        yield


def runner_active(warehouse: Path) -> bool:
    """Is a repeating `cdc run` alive? Right even if one was killed: its lock died with it."""
    return is_held(warehouse / "cdc-runner.lock")


def mark_running(warehouse: Path) -> None:
    """Note that a repeating `cdc run` has begun. Unlike its lock, the note survives a restart of the computer."""
    (warehouse / RUNNING_FILE).touch()


def clear_running(warehouse: Path) -> None:
    """It was ended on purpose, or by an error that is shown elsewhere."""
    (warehouse / RUNNING_FILE).unlink(missing_ok=True)


def noted_running(warehouse: Path) -> bool:
    """Has a repeating `cdc run` begun that hasn't decided to end? See deciding()."""
    return (warehouse / RUNNING_FILE).exists()


@contextmanager
def deciding(warehouse: Path):
    """Held for the moment in which a run looks for the last time whether it has to end, and clears its note if so, and in which a
    request to stop is withdrawn. So whoever withdraws one knows whether the run still sees that."""
    with exclusive(warehouse / "cdc-stop.lock", "Another process is starting or stopping this replication; try again", 10):
        yield


def interrupted(warehouse: Path) -> bool:
    """Did a repeating `cdc run` end without anyone stopping it, such as with the computer?"""
    return (warehouse / RUNNING_FILE).exists() and not stop_requested(warehouse) and not runner_active(warehouse)


def request_stop(warehouse: Path) -> None:
    """Ask a repeating `cdc run` in another process to end after its current capture."""
    (warehouse / STOP_FILE).touch()


def clear_stop_request(warehouse: Path) -> None:
    """Forget an earlier request_stop()."""
    (warehouse / STOP_FILE).unlink(missing_ok=True)


def last_stop_request(warehouse: Path) -> int | None:
    """When request_stop() was last called (st_mtime_ns); None if that was forgotten."""
    try:
        return (warehouse / STOP_FILE).stat().st_mtime_ns
    except FileNotFoundError:
        return None


def forget_stop_request(warehouse: Path, earlier: int | None) -> None:
    """Forget the request that last_stop_request() gave as `earlier`, but never a newer one, whenever it is made: the file is moved
    away before it is looked at, so that a request from now on makes a file of its own."""
    if earlier is None:
        return
    asked, moved = warehouse / STOP_FILE, warehouse / f"{STOP_FILE}.old"
    try:
        asked.replace(moved)
    except FileNotFoundError:
        return
    if moved.stat().st_mtime_ns == earlier:
        moved.unlink()
    else:
        moved.replace(asked)


def stop_requested(warehouse: Path) -> bool:
    """Has request_stop() been called since clear_stop_request()?"""
    return (warehouse / STOP_FILE).exists()


@contextmanager
def exclusive(path: Path, busy: str, wait_s: float = 0):
    """Hold a SQLite file's exclusive lock, or raise Busy with this message."""
    con = sqlite3.connect(path, timeout=wait_s, isolation_level=None)
    try:
        try:
            con.execute("PRAGMA journal_mode = MEMORY")          # nothing is ever saved in it, and a full disk has no room for a journal
            con.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as error:
            if error.sqlite_errorcode & 0xFF not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                raise                                 # it isn't someone else's lock
            raise Busy(busy) from None
        yield
    finally:
        con.close()


def is_held(path: Path) -> bool:
    """Does any process hold this lock? Also yes if that can't be found out, such as in a folder that can only be read."""
    if not path.exists():
        return False
    try:
        with exclusive(path, ""):
            return False
    except (Busy, sqlite3.OperationalError):
        return True
