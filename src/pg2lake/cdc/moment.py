"""One moment that a source table and its replicated copy both show, so `verify` can compare them while the application
keeps writing.

  1. The source gives a snapshot of the database together with its exact place in the log (sources/logs.py, present_moment).
     Postgres does so by creating a temporary replication slot, MySQL while the table is locked for a moment. A position and
     a snapshot asked for separately could show different transactions.
  2. The changes up to that position are applied to the copy, and no later ones: the CDC lock is held meanwhile.
  3. The copy's version is noted. From here on replication can continue, because both sides are fixed: the snapshot by an
     open transaction, and the version by state.reading(), which keeps its files from being deleted.

Snapshots don't cover everything: after TRUNCATE or a rewriting ALTER TABLE, an older snapshot sees an empty table in Postgres and
an error in MySQL. So the table is locked against both (not against reads and writes) from the snapshot until the check is over.

If the source changed rows of the table without logging it, the copy can differ although everything in the log was applied. The plan
knows such tables (out_of_date.py), and the moment says so.
"""

import time
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace
from typing import Any

from ..connection import workspaces
from ..connection.config import Settings
from ..copies.lakehouse import get_catalog
from ..sources import logs
from ..sources.changes import LogWaits, TooSlow
from . import out_of_date, state
from .main import CDC, NotReady


@dataclass(frozen=True)
class Moment:
    """Where both sides stand.

    settings   for reading the source at this moment: connect with these, then adopt `snapshot`
    target     the copy that is held: "iceberg", or "iceberg@<name>" for another replication than the main one
    snapshot   the name of the source's snapshot, or
    con        the only connection that shows it (see changes.Present). It is closed with the moment
    position   its place in the source's log, as text
    metadata   the metadata file of the copy's version
    version    the id of that version; None if the table never had any data
    unlogged   why the copy may differ all the same, and when it is copied again. "" if everything was logged
    """
    settings: Settings
    target: str
    table: str
    snapshot: str
    position: str
    metadata: str
    version: int | None
    con: Any = None
    unlogged: str = ""


def replicated(settings: Settings, table: str) -> bool:
    """Whether the replication these settings belong to keeps a copy of the table up to date."""
    if settings.kind not in logs.LOGS:
        return False
    p = state.load(settings.warehouse)
    return p is not None and p.state == "replicating" and table in p.tables


@contextmanager
def same_moment(settings: Settings, table: str, timeout_s: float) -> Iterator[Moment]:
    """Bring the copy of one replication (`settings`) to the source's present moment and hold both there. NotReady if that takes over `timeout_s`; a
    round of changes that has begun is finished first. The check itself has no limit."""
    log, deadline = logs.of(settings), time.monotonic() + timeout_s

    def left() -> float:
        """Seconds until the limit."""
        if (seconds := deadline - time.monotonic()) <= 0:
            raise NotReady(f"it took over {timeout_s:g} s")
        return seconds

    with ExitStack() as held:
        try:
            lock = held.enter_context(ExitStack())
            lock.enter_context(state.lock(settings.warehouse, left()))
        except state.Busy as e:
            raise NotReady(str(e)) from None
        try:
            now = held.enter_context(log.present_moment(settings, table, left))
        except TooSlow as e:
            raise NotReady(str(e)) from None
        try:
            CDC(settings).catch_up(now.position, deadline)
        except LogWaits as e:
            raise NotReady(str(e).rstrip(".")) from None
        p = state.load(settings.warehouse)
        unlogged = out_of_date.explained(p, table, time.time()) if table in p.out_of_date else ""
        found = get_catalog(settings).load_table((settings.namespace, table))
        version = found.current_snapshot()
        held.enter_context(state.reading(settings.warehouse))
        lock.close()                                  # replication can go on
        source = replace(workspaces.project(settings), dsn=now.dsn)
        yield Moment(source, workspaces.target_of(settings), table, now.snapshot, log.position_text(now.position),
                     found.metadata_location, version.snapshot_id if version else None, now.con, unlogged)
