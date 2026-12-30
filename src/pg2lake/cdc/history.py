"""Snapshot records, and the list of change-log files, in warehouse/pg2lake.db.

A snapshot is one capture of the database: the state of every replicated table at one position in
Postgres's log. This module only stores and finds records:
  recorder.py    decides when they are written
  change_log.py  writes the files listed here
"""

import json
import sqlite3
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from pathlib import Path

FIRST, SCHEDULED, MANUAL = "first", "scheduled", "manual"
RUNNING, DONE, INTERRUPTED = "running", "done", "interrupted"
LEFT, DELETED = "left", "deleted"

SCHEMA = """
CREATE TABLE IF NOT EXISTS cdc_snapshots (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    captured_at REAL NOT NULL,
    keep        INTEGER NOT NULL,
    status      TEXT NOT NULL,
    body        TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cdc_change_files (
    path             TEXT PRIMARY KEY,
    table_name       TEXT NOT NULL,
    first_snapshot   INTEGER NOT NULL,
    last_snapshot    INTEGER NOT NULL,
    end_position     INTEGER NOT NULL,
    changes          INTEGER NOT NULL,
    bytes            INTEGER NOT NULL,
    newest_commit_us INTEGER NOT NULL
);
"""
COPIED_AGAIN = """
CREATE TABLE cdc_copied_again (
    table_name  TEXT NOT NULL,
    snapshot_id INTEGER NOT NULL,
    captured_at REAL NOT NULL,
    PRIMARY KEY (table_name, snapshot_id)
)"""


@dataclass
class TableState:
    """One table in one snapshot.

    version   id of the Iceberg version that holds the data; None for a table that was always empty
    copied    the table was copied again as a whole, so rows can differ that aren't among the changes
    replacing  while that is done: a mark that the table gets with the new rows. It says after a crash whether they are in it
    moved     if that version stayed behind when the replication moved to another folder: LEFT or DELETED
    """
    version: int | None = None
    rows: int = 0
    inserts: int = 0
    updates: int = 0
    deletes: int = 0
    truncates: int = 0
    moved: str = ""
    copied: bool = False
    replacing: str = ""

    @property
    def changes(self) -> int:
        """Changes captured in this snapshot."""
        return self.inserts + self.updates + self.deletes + self.truncates


@dataclass
class Snapshot:
    """One capture of all replicated tables.

    captured_at  Postgres's clock when `position` was read: every commit before it is included
    position     position in Postgres's log
    seconds      how long the capture took
    keep         never expires (manual snapshots, until they are deleted)
    """
    kind: str
    captured_at: float
    position: int
    name: str = ""
    status: str = RUNNING
    keep: bool = False
    seconds: float = 0.0
    transactions: int = 0
    tables: dict[str, TableState] = field(default_factory=dict)
    id: int | None = None

    @property
    def changes(self) -> int:
        """Changes captured, over all tables."""
        return sum(t.changes for t in self.tables.values())


@dataclass(frozen=True)
class ChangeFile:
    """One file of the change log. After files are merged, one can hold several snapshots' changes."""
    path: str
    table: str
    first_snapshot: int
    last_snapshot: int
    end_position: int
    changes: int
    bytes: int
    newest_commit_us: int


@contextmanager
def _database(warehouse: Path):
    """A connection that commits on success, rolls back on an error, and is always closed."""
    warehouse.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(warehouse / "pg2lake.db", timeout=10)
    try:
        con.executescript(SCHEMA)
        if not _has_copied_again(con):
            _create_copied_again(con)
        with con:
            yield con
    finally:
        con.close()


def _has_copied_again(con: sqlite3.Connection) -> bool:
    """Whether the list of tables that were copied again exists."""
    return con.execute("SELECT 1 FROM sqlite_master WHERE name = 'cdc_copied_again'").fetchone() is not None


def _create_copied_again(con: sqlite3.Connection) -> None:
    """Create the list of tables that were copied again, with what the snapshots of earlier versions say. In one step and only once:
    what is forgotten later must not come back."""
    with con:
        con.execute("BEGIN IMMEDIATE")
        if _has_copied_again(con):              # another process was faster, and may have forgotten some since
            return
        con.execute(COPIED_AGAIN)
        con.execute("INSERT INTO cdc_copied_again SELECT t.key, s.id, s.captured_at FROM cdc_snapshots s, "
                    "json_each(s.body, '$.tables') t WHERE json_extract(t.value, '$.copied')")


# ---------------------------------------------------------------- snapshots

def save(warehouse: Path, snapshot: Snapshot) -> Snapshot:
    """Insert the snapshot, or update it if it was saved before. Fills in its id."""
    body = asdict(snapshot)
    for stored_elsewhere in ("id", "captured_at", "keep", "status"):
        del body[stored_elsewhere]
    with _database(warehouse) as con:
        cursor = con.execute(
            "INSERT OR REPLACE INTO cdc_snapshots (id, captured_at, keep, status, body) VALUES (?, ?, ?, ?, ?)",
            (snapshot.id, snapshot.captured_at, snapshot.keep, snapshot.status, json.dumps(body)))
        snapshot.id = cursor.lastrowid
        con.executemany("INSERT OR REPLACE INTO cdc_copied_again VALUES (?, ?, ?)",
                        [(table, snapshot.id, snapshot.captured_at) for table, now in snapshot.tables.items() if now.copied])
    return snapshot


def _to_snapshot(row: tuple) -> Snapshot:
    """A database row as a Snapshot."""
    snapshot_id, captured_at, keep, status, body = row
    fields = json.loads(body)
    fields["tables"] = {name: TableState(**state) for name, state in fields["tables"].items()}
    return Snapshot(id=snapshot_id, captured_at=captured_at, keep=bool(keep), status=status, **fields)


def snapshots(warehouse: Path, limit: int | None = None, status: str | None = None) -> list[Snapshot]:
    """Saved snapshots, newest first."""
    query = "SELECT id, captured_at, keep, status, body FROM cdc_snapshots"
    values: list = []
    if status is not None:
        query += " WHERE status = ?"
        values.append(status)
    query += " ORDER BY id DESC"
    if limit is not None:
        query += " LIMIT ?"
        values.append(limit)
    with _database(warehouse) as con:
        return [_to_snapshot(row) for row in con.execute(query, values)]


def snapshot(warehouse: Path, snapshot_id: int) -> Snapshot | None:
    """One snapshot, or None if there is none with that id."""
    with _database(warehouse) as con:
        row = con.execute("SELECT id, captured_at, keep, status, body FROM cdc_snapshots WHERE id = ?",
                          (snapshot_id,)).fetchone()
    return _to_snapshot(row) if row else None


def delete_snapshot(warehouse: Path, snapshot_id: int) -> None:
    """Forget one snapshot. Its changes stay in the change log."""
    with _database(warehouse) as con:
        con.execute("DELETE FROM cdc_snapshots WHERE id = ?", (snapshot_id,))


def delete_snapshots_before(warehouse: Path, captured_before: float) -> None:
    """Forget old snapshots, except kept ones."""
    with _database(warehouse) as con:
        con.execute("DELETE FROM cdc_snapshots WHERE captured_at < ? AND NOT keep AND status <> ?",
                    (captured_before, RUNNING))


def copied_again(warehouse: Path) -> dict[str, float]:
    """The tables that were copied again as a whole, and when last. Their lists of changes aren't complete. Kept apart from the
    snapshots, because a snapshot can be deleted while its changes stay."""
    with _database(warehouse) as con:
        return dict(con.execute("SELECT table_name, max(captured_at) FROM cdc_copied_again GROUP BY table_name ORDER BY table_name"))


def forget_copied_again(warehouse: Path, captured_before: float) -> None:
    """Forget that tables were copied again before this time, unless the change log still has changes from then or earlier."""
    with _database(warehouse) as con:
        con.execute("DELETE FROM cdc_copied_again AS c WHERE captured_at < ? AND NOT EXISTS (SELECT 1 FROM cdc_change_files f "
                    "WHERE f.table_name = c.table_name AND f.first_snapshot <= c.snapshot_id)", (captured_before,))


def after_move(warehouse: Path, versions: dict[str, dict], what_happened: str) -> None:
    """Correct the snapshots after the replication moved (`versions` as in move_record.Move). The version that moved has
    another id now; the others stayed behind: `what_happened` is LEFT or DELETED. Doing it twice changes nothing more."""
    with _database(warehouse) as con:
        for snapshot_id, body in con.execute("SELECT id, body FROM cdc_snapshots").fetchall():
            fields = json.loads(body)
            for table, state in fields["tables"].items():
                ids = versions.get(table)
                if ids and state["version"] == ids["old"] and ids["old"] is not None:
                    state["version"] = ids["new"]
                elif ids and state["version"] in ids["all"]:
                    state["moved"] = what_happened
            if (new := json.dumps(fields)) != body:
                con.execute("UPDATE cdc_snapshots SET body = ? WHERE id = ?", (new, snapshot_id))


# ---------------------------------------------------------------- change-log files

def add_change_file(warehouse: Path, file: ChangeFile) -> None:
    """List a finished change-log file. Until this is done, readers don't see it."""
    replace_change_files(warehouse, [], file)


def replace_change_files(warehouse: Path, old: list[ChangeFile], new: ChangeFile | None) -> None:
    """Take files off the list and add one, in a single step, so a reader never sees changes twice."""
    with _database(warehouse) as con:
        con.executemany("DELETE FROM cdc_change_files WHERE path = ?", [(f.path,) for f in old])
        if new is not None:
            con.execute("INSERT OR REPLACE INTO cdc_change_files VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        (new.path, new.table, new.first_snapshot, new.last_snapshot, new.end_position,
                         new.changes, new.bytes, new.newest_commit_us))


def change_files(warehouse: Path, table: str | None = None) -> list[ChangeFile]:
    """Listed change-log files, newest changes first."""
    query, values = "SELECT * FROM cdc_change_files", []
    if table is not None:
        query += " WHERE table_name = ?"
        values.append(table)
    query += " ORDER BY end_position DESC, last_snapshot DESC"
    with _database(warehouse) as con:
        return [ChangeFile(*row) for row in con.execute(query, values)]
