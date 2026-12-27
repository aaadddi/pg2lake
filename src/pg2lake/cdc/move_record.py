"""What is known about a replication's latest move to another folder (move.py), in warehouse/pg2lake.db.

It is written before each step, for two readers: the interface shows how far the move is, and `move.repair` finishes or
undoes one whose process ended in the middle.
"""

import json
import sqlite3
import time
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from pathlib import Path

from . import state

SCHEMA = "CREATE TABLE IF NOT EXISTS cdc_move (id INTEGER PRIMARY KEY CHECK (id = 1), body TEXT NOT NULL)"
COPYING, SWITCHING, DONE, FAILED, CANCELLED = "copying", "switching", "done", "failed", "cancelled"
CANCEL_FILE = "cdc-move-cancel"


@dataclass
class Move:
    """One move.

    source, folder  the folders it goes from and to
    every_s         seconds between snapshots after the move
    delete_old      delete the old files at the end
    files, bytes    what has to be copied, as far as known: it can grow while the replication goes on
    old, new        table -> its own folder, before and after
    versions        table -> {"all": version ids the old table had, "old": its current one, "new": the same data in the new
                    table}; filled in just before the switch
    message         why it failed, or what couldn't be done after it worked
    leftovers       folders of tables that still have to be deleted: old ones, or those of a failed move
    tried_at        when deleting them last failed
    """
    source: str
    folder: str
    every_s: float
    delete_old: bool = False
    step: str = COPYING
    files: int = 0
    copied_files: int = 0
    bytes: int = 0
    copied_bytes: int = 0
    old: dict[str, str] = field(default_factory=dict)
    new: dict[str, str] = field(default_factory=dict)
    versions: dict[str, dict] = field(default_factory=dict)
    message: str = ""
    leftovers: list[str] = field(default_factory=list)
    tried_at: float = 0
    started_at: float = field(default_factory=time.time)
    finished_at: float | None = None

    @property
    def unfinished(self) -> bool:
        """Not at an end yet. If no process is working on it either, it was cut short."""
        return self.step in (COPYING, SWITCHING)


def load(warehouse: Path) -> Move | None:
    """The latest move, or None if there never was one. Creates nothing."""
    if not (warehouse / "pg2lake.db").exists():
        return None
    con = sqlite3.connect(warehouse / "pg2lake.db", timeout=10)
    try:
        row = con.execute("SELECT body FROM cdc_move").fetchone()
    except sqlite3.OperationalError:            # the table isn't there
        return None
    finally:
        con.close()
    return Move(**json.loads(row[0])) if row else None


def save(warehouse: Path, move: Move) -> None:
    """Save the move, replacing what was known about it or an earlier one."""
    con = sqlite3.connect(warehouse / "pg2lake.db", timeout=10)
    try:
        with con:
            con.execute(SCHEMA)
            con.execute("INSERT OR REPLACE INTO cdc_move VALUES (1, ?)", (json.dumps(asdict(move)),))
    finally:
        con.close()


@contextmanager
def mover(warehouse: Path):
    """Held by the process that moves the replication, from the first file to the last."""
    # A moment's wait, because active() takes the lock for an instant.
    with state.exclusive(warehouse / "cdc-move.lock", "This replication is being moved already", 2):
        yield


def active(warehouse: Path) -> bool:
    """Is a process moving this replication? Right even if one was killed: its lock died with it."""
    return state.is_held(warehouse / "cdc-move.lock")


def request_cancel(warehouse: Path) -> None:
    """Ask the process that moves this replication to stop. It is too late once the tables were switched."""
    (warehouse / CANCEL_FILE).touch()


def clear_cancel_request(warehouse: Path) -> None:
    """Forget an earlier request_cancel()."""
    (warehouse / CANCEL_FILE).unlink(missing_ok=True)


def cancel_requested(warehouse: Path) -> bool:
    """Has request_cancel() been called since clear_cancel_request()?"""
    return (warehouse / CANCEL_FILE).exists()
