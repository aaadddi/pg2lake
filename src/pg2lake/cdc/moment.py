"""One moment that a source table and its replicated copy both show, so `verify` can compare them while the application
keeps writing.

  1. Postgres gives a snapshot of the database together with its exact place in the log, by creating a temporary
     replication slot. A position and a snapshot asked for separately could show different transactions.
  2. The changes up to that position are applied to the copy, and no later ones: the CDC lock is held meanwhile.
  3. The copy's version is noted. From here on replication can continue, because both sides are fixed: the snapshot by an
     open transaction, and the version by state.reading(), which keeps its files from being deleted.

Snapshots don't cover everything: after TRUNCATE or a rewriting ALTER TABLE, an older snapshot sees an empty table. So the
table is locked against both (not against reads and writes) from before the snapshot until the check is over.
"""

import time
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace

from psycopg.conninfo import conninfo_to_dict, make_conninfo

from ..connection import workspaces
from ..connection.config import Settings
from ..copies.lakehouse import get_catalog
from . import postgres, state
from .main import CDC, NotReady
from .pgoutput import lsn_to_str

# A reader waits this long for its table lock. It could wait for ever otherwise: behind an ALTER TABLE that itself waits
# for the check to end.
READER_LOCK_WAIT_S = 10


@dataclass(frozen=True)
class Moment:
    """Where both sides stand.

    settings   for reading the source at this moment: connect with these, then adopt `snapshot`
    target     the copy that is held: "iceberg", or "iceberg@<name>" for another replication than the main one
    snapshot   the name of the Postgres snapshot
    position   its place in Postgres's log, as text
    metadata   the metadata file of the copy's version
    version    the id of that version; None if the table never had any data
    """
    settings: Settings
    target: str
    table: str
    snapshot: str
    position: str
    metadata: str
    version: int | None


def replicated(settings: Settings, table: str) -> bool:
    """Whether the replication these settings belong to keeps a copy of the table up to date."""
    if settings.kind != "postgres":
        return False
    p = state.load(settings.warehouse)
    return p is not None and p.state == "replicating" and table in p.tables


@contextmanager
def same_moment(settings: Settings, table: str, timeout_s: float) -> Iterator[Moment]:
    """Bring the copy of one replication (`settings`) to the source's present moment and hold both there. NotReady if that takes over `timeout_s`; a
    round of changes that has begun is finished first. The check itself has no limit."""
    deadline = time.monotonic() + timeout_s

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
            with (postgres.table_lock(settings, table, left()),
                  postgres.temporary_slot(settings, left()) as (position, snapshot)):
                name = held.enter_context(postgres.hold_snapshot(settings, snapshot, table))
        except postgres.TooSlow as e:
            raise NotReady(str(e)) from None
        CDC(settings).catch_up(position, deadline)
        found = get_catalog(settings).load_table((settings.namespace, table))
        version = found.current_snapshot()
        held.enter_context(state.reading(settings.warehouse))
        lock.close()                                  # replication can go on
        options = f"{conninfo_to_dict(settings.dsn).get('options') or ''} -c lock_timeout={READER_LOCK_WAIT_S}s"
        source = replace(workspaces.project(settings), dsn=make_conninfo(settings.dsn, options=options.strip()))
        yield Moment(source, workspaces.target_of(settings), table, name,
                     lsn_to_str(position), found.metadata_location, version.snapshot_id if version else None)
