"""Records what a capture did: its snapshot record and its change-log files.

Order of events for each table, so that a crash at any point can be repaired:
  1. the change-log file is written          (not listed: readers ignore it)
  2. the table is committed with its position
  3. the file is listed and the record is updated
recover() repairs a capture that stopped in between, by comparing files with the tables' positions.
"""

import re
import uuid
from pathlib import Path

from ..connection.config import Settings
from . import change_log, history, iceberg, versions
from .history import DONE, INTERRUPTED, MANUAL, RUNNING, Snapshot, TableState


class Recorder:
    """Builds one snapshot record while the capture runs.

    A scheduled capture that finds no changes leaves no record; a manual one always does.
    """

    def __init__(self, settings: Settings, kind: str, name: str, captured_at: float, position: int):
        """Begin a capture. A manual one is recorded straight away, a scheduled one with its first change."""
        self.settings = settings
        self.snapshot = Snapshot(kind, captured_at, position, name, keep=kind == MANUAL)
        if kind == MANUAL:
            self._save()

    def _save(self) -> None:
        """Write the record as it is now."""
        history.save(self.settings.warehouse, self.snapshot)

    def change_file(self, table: str, end_position: int) -> Path:
        """Where to write a table's next changes. The first call creates the record."""
        if self.snapshot.id is None:
            self._save()
        return change_log.file_path(self.settings, table, self.snapshot.id, end_position)

    def applied(self, table: str, path: Path, end_position: int) -> None:
        """The table is committed: list its change file and count its changes."""
        _adopt(self.settings, self.snapshot, table, path, end_position)
        self._save()

    def copying(self, table: str) -> str:
        """All rows of the table are about to be replaced. Returns the mark for iceberg.replace_rows()."""
        mark = self.snapshot.tables.setdefault(table, TableState()).replacing = uuid.uuid4().hex
        self._save()
        return mark

    def copied(self, table: str) -> None:
        """The table was copied again as a whole."""
        state = self.snapshot.tables[table]
        state.copied, state.replacing = True, ""
        self._save()

    def moved_on(self, captured_at: float, position: int) -> None:
        """The capture goes on to a later moment."""
        self.snapshot.captured_at, self.snapshot.position = captured_at, position

    def finish(self, tables: list[str], seconds: float, transactions: int) -> Snapshot | None:
        """Complete the record with every table's version. Returns None if there was nothing to record."""
        if self.snapshot.id is None:
            return None
        _settle(self.settings, self.snapshot)
        if self.snapshot.kind != MANUAL and not _did_something(self.snapshot):          # copying a table again failed
            history.delete_snapshot(self.settings.warehouse, self.snapshot.id)
            return None
        self.snapshot.seconds, self.snapshot.transactions = seconds, transactions
        _complete(self.settings, self.snapshot, tables, DONE)
        return self.snapshot


def record_first_snapshot(settings: Settings, rows: dict[str, int], captured_at: float, position: int,
                          seconds: float) -> Snapshot:
    """The record of the full copy that replication starts from."""
    first = Snapshot(history.FIRST, captured_at, position, seconds=seconds)
    history.save(settings.warehouse, first)
    _complete(settings, first, list(rows), DONE)
    return first


def recover(settings: Settings, tables: list[str], positions: dict[str, int]) -> None:
    """Repair captures that were cut short. Call it with the CDC lock held and no capture running.

    A change file whose table reached the file's position belongs to a committed change and is listed.
    Any other unlisted file was never applied: its changes will be read from Postgres again.
    """
    unfinished = {s.id: s for s in history.snapshots(settings.warehouse, status=RUNNING)}
    for table, path, snapshot_id, end_position in _unlisted(settings, tables, positions, unfinished):
        if snapshot_id is None:
            path.unlink()
        else:
            _adopt(settings, unfinished[snapshot_id], table, path, end_position)
    for snapshot in unfinished.values():
        _settle(settings, snapshot)
        if _did_something(snapshot):
            _complete(settings, snapshot, tables, INTERRUPTED)
        else:
            history.delete_snapshot(settings.warehouse, snapshot.id)


def delete_unapplied(settings: Settings, tables: list[str], positions: dict[str, int]) -> None:
    """Only the part of recover() that deletes change files that were never applied. It writes nothing, so a full disk doesn't stop it."""
    unfinished = {s.id for s in history.snapshots(settings.warehouse, status=RUNNING)}
    for _, path, snapshot_id, _ in _unlisted(settings, tables, positions, unfinished):
        if snapshot_id is None:
            path.unlink()


def _unlisted(settings: Settings, tables: list[str], positions: dict[str, int], unfinished) -> list[tuple]:
    """Change files that aren't in the history: (table, path, snapshot id, end position). The last two are None if it was never applied.
    `unfinished` has the ids of the snapshots that were cut short."""
    listed, found = {f.path for f in history.change_files(settings.warehouse)}, []
    for table in tables:
        for path in sorted(change_log.folder(settings, table).glob("*.parquet")):
            if str(path) in listed:
                continue
            name = re.fullmatch(r"(\d+)-(\d+)", path.stem)
            applied = name and int(name[1]) in unfinished and int(name[2]) <= positions[table]
            found.append((table, path, int(name[1]), int(name[2])) if applied else (table, path, None, None))
    return found


def _settle(settings: Settings, snapshot: Snapshot) -> None:
    """Find out whether the replacing of a table's rows that wasn't noted as done has happened: then the table has its mark."""
    for table, state in snapshot.tables.items():
        if state.replacing:
            state.copied = iceberg.last_replaced(settings, table) == state.replacing
            state.replacing = ""


def _did_something(snapshot: Snapshot) -> bool:
    """Is there anything to show in the history?"""
    return bool(snapshot.changes) or any(t.copied for t in snapshot.tables.values())


def _adopt(settings: Settings, snapshot: Snapshot, table: str, path: Path, end_position: int) -> None:
    """List a change file and add its counts to the snapshot."""
    file, counts = change_log.describe_file(table, path, end_position)
    history.add_change_file(settings.warehouse, file)
    state = snapshot.tables.setdefault(table, TableState())
    state.inserts += counts.get("insert", 0)
    state.updates += counts.get("update", 0)
    state.deletes += counts.get("delete", 0)
    state.truncates += counts.get("truncate", 0)


def _complete(settings: Settings, snapshot: Snapshot, tables: list[str], status: str) -> None:
    """Note which version of each table the snapshot is, protect those of a kept one, and save it."""
    for table in tables:
        state = snapshot.tables.setdefault(table, TableState())
        state.version, state.rows = versions.current(settings, table)
        if snapshot.keep and state.version is not None:
            versions.keep(settings, table, state.version, snapshot.id)
    snapshot.status = status
    history.save(settings.warehouse, snapshot)
