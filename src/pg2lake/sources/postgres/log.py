"""Postgres's write-ahead log, as sources/logs.py describes it: a publication and a replication slot for each replication.

The SQL is in replication.py and the message format in pgoutput.py; this module says when to use which.
"""

from contextlib import ExitStack, contextmanager

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from ...connection.duck import connect_with_source
from ..changes import LogBroken, LogStatus
from . import replication
from .pgoutput import decode, lsn_to_int, lsn_to_str
from .replication import check, connect, converter, current_position, describe_table

__all__ = ["CONNECTION_ERRORS", "check", "connect", "converter", "current_position", "decode", "describe_table"]

CONNECTION_ERRORS = (psycopg.OperationalError,)
SAVES_LOG = False                            # the slot makes Postgres keep it
LOGS_ALL_CHANGES = True
# A reader waits this long for its table lock. It could wait for ever otherwise: behind an ALTER TABLE that itself waits
# for the check to end.
READER_LOCK_WAIT_S = 10

position_text, position_number = lsn_to_str, lsn_to_int


# ---------------------------------------------------------------- setting up and removing

def plan(conn, schema: str, p, name: str, others: list) -> None:
    """Name the slot and publication, and note the REPLICA IDENTITY to put back later for tables that need FULL. One that
    another replication turned on already is noted here too: whichever of them is removed last puts it back."""
    p.slot = p.publication = name
    known = {table: identity for other in others for table, identity in other.identities.items()}
    found = [describe_table(conn, schema, t) for t in p.tables]
    p.identities = {t.name: t.identity if t.needs_full else known[t.name] for t in found
                    if t.needs_full or (not t.keys and t.name in known)}


def prepare(conn, schema: str, p) -> None:
    """Turn on complete old rows where needed, then publish the tables. In this order: Postgres refuses updates to a
    published table it can't identify rows in, which would break the application."""
    for table in p.identities:
        replication.set_replica_identity(conn, schema, table, "FULL")
    replication.create_publication(conn, p.publication, schema, p.tables)


def undo(settings, conn, p) -> None:
    """Remove the slot and publication, then put the table settings back (after the publication, as in prepare).
    Without a name, plan() never ran, so there is nothing to take back."""
    if not p.slot:
        return
    replication.drop(conn, p.slot, p.publication)
    for table, identity in p.identities.items():
        replication.restore_replica_identity(conn, settings.schema, table, identity)


@contextmanager
def first_snapshot(settings, conn, p):
    """Create the slot. Its exported snapshot shows the database exactly at the slot's position."""
    with replication.create_slot(settings, p.slot) as (position, snapshot):
        _, clock = current_position(conn)
        con = connect_with_source(settings)
        try:
            adopt(con, snapshot)
            yield position, clock, con
        finally:
            con.close()


# ---------------------------------------------------------------- reading

@contextmanager
def collecting(settings, p, wait_s: float = 2):
    """Nothing to do."""
    yield None


def readable(settings, p, until: int) -> int:
    """The slot has everything."""
    return until


def unlogged(settings, conn, p) -> tuple[list[dict], dict[str, str]]:
    """Nothing: Postgres logs what foreign keys change, too."""
    return [], {}


def new_snapshot(settings, conn, p, tables: list[str]):
    """Never needed, because nothing is missing in the log."""
    raise ValueError("Tables replicated from Postgres are never copied again")


def check_log(settings, conn, p) -> None:
    """Is the slot still there with everything after our position, and does it still get every table's changes?"""
    now = status(settings, conn, p)
    if now.state == LogStatus.MISSING:
        raise LogBroken(f"The replication slot {p.slot} is gone, so changes were lost")
    if now.lost:
        raise LogBroken("Postgres removed WAL that was not read yet (max_slot_wal_keep_size)")
    if gone := set(p.tables) - replication.published(conn, p.publication, settings.schema):
        raise LogBroken(f"No longer published: {', '.join(sorted(gone))} (dropped, renamed, or removed "
                        "from the publication)")


def check_restart(settings, conn, p) -> None:
    """The slot has kept everything, or says that it hasn't."""
    check_log(settings, conn, p)


def check_table(conn, schema: str, p, table: str) -> None:
    """Does Postgres still log complete old rows for a table that is matched by them?"""
    if not p.keys[table] and describe_table(conn, schema, table).identity != "FULL":
        raise LogBroken(f"The REPLICA IDENTITY of {table} is no longer FULL, so Postgres doesn't log complete old rows "
                        "and changes can't be matched")


def read_round(settings, conn, p, until: int, limit: int | None = None):
    """Peek at the slot: reading doesn't move it, confirm() does."""
    size = () if limit is None else (limit,)
    for lsn, raw in replication.read_round(conn, p.slot, p.publication, until, *size):
        if (message := decode(raw)) is not None:
            yield lsn, message, raw


def confirm(settings, conn, p, position: int) -> None:
    """Move the slot, so Postgres may delete the WAL before `position`."""
    replication.confirm(conn, p.slot, position)


def status(settings, conn, p) -> LogStatus:
    """The slot's state and the WAL kept for it."""
    slot = replication.slot_status(conn, p.slot)
    return LogStatus(slot["wal_status"], slot["held_bytes"]) if slot else LogStatus(LogStatus.MISSING, None)


def behind(conn, p, now: int) -> int:
    """Positions are bytes."""
    return max(0, now - p.position)


def warnings(settings) -> dict[str, str]:
    """None: the size of the slot is in its status."""
    return {}


# ---------------------------------------------------------------- one moment, for verify

@contextmanager
def present_moment(settings, table: str, left):
    """A temporary slot gives the position and snapshot of now. The snapshot is held after the slot is gone, with the table
    locked against TRUNCATE and ALTER TABLE, from before the snapshot until the block ends."""
    with ExitStack() as held:
        with (replication.table_lock(settings, table, left()),
              replication.temporary_slot(settings, left()) as (position, snapshot)):
            name = held.enter_context(replication.hold_snapshot(settings, snapshot, table))
        options = f"{conninfo_to_dict(settings.dsn).get('options') or ''} -c lock_timeout={READER_LOCK_WAIT_S}s"
        yield position, name, make_conninfo(settings.dsn, options=options.strip())


def adopt(con, snapshot: str) -> None:
    """Begin a transaction that shows an exported snapshot. It has to be adopted before the transaction's first query."""
    con.execute("BEGIN")
    con.execute(f"SELECT * FROM postgres_query('src', 'SET TRANSACTION SNAPSHOT ''{snapshot}''')").fetchall()
