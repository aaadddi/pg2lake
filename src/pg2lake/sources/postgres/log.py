"""Postgres's write-ahead log, as sources/logs.py describes it: a publication and a replication slot for each replication.

The SQL is in replication.py and the message format in pgoutput.py; this module says when to use which.
"""

from contextlib import ExitStack, contextmanager
from dataclasses import replace

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from ...connection.duck import connect_with_source
from ..changes import Delete, Insert, LogBroken, LogStatus, LogTexts, Present, ReadElsewhere, Relation, Truncate, Update
from . import checks, replication
from .checks import check, connection_failed, setup_sql, visible_tables
from .pgoutput import decode as decode_message
from .pgoutput import lsn_to_int, lsn_to_str
from .replication import connect, converter, current_position, describe_table
from .source import schemas

__all__ = ["CONNECTION_ERRORS", "check", "connect", "connection_failed", "converter", "current_position", "describe_table", "schemas", "setup_sql",
           "visible_tables"]

CONNECTION_ERRORS = (psycopg.OperationalError,)
SAVES_LOG = False                            # the slot makes Postgres keep it
LOGS_ALL_CHANGES = True
SHOWS_ALL_TABLES = True
CAN_HIDE_CHANGES = False
READY_MADE_PUBLICATION = True
TEXTS = LogTexts(
    log="WAL",
    about="Postgres writes every change to this log first. pg2lake reads changes from it, not from your tables.",
    copying="Creating the replication slot and copying the tables…",
    creates="This creates a publication and a replication slot in your Postgres. From then on Postgres keeps its log until pg2lake reads "
            "it, which can fill its disk if replication is set up but never run. **Stop replicating** on the replication's page "
            "removes both.",
    since="It includes other tables and Postgres's own entries. Postgres also changes to a new log file from time to time and then counts "
          "the whole last one, even if it is nearly empty: 64 MB on Amazon RDS.",
    kept="Log kept by Postgres",
    kept_help="Postgres keeps its log until every replication has read it. This is what the one furthest behind needs.",
    stopped="Postgres keeps its log until you start it again, which can fill its disk.",
    ends="Postgres no longer keeps its log for this replication.",
    removes="Removes the publication and replication slot from Postgres.",
    keep="Otherwise Postgres keeps its log for it.",
    sends="Postgres sends the new values, and only the key of a deleted row. The old values shown in \"before\" come from the copy.",
    sends_rows="This table is replicated without a primary key, so Postgres sends the complete old row as well.")
# A reader waits this long for its table lock. It could wait for ever otherwise: behind an ALTER TABLE that itself waits
# for the check to end.
READER_LOCK_WAIT_S = 10

position_text, position_number = lsn_to_str, lsn_to_int


# ---------------------------------------------------------------- setting up and removing

def plan(conn, schema: str, p, name: str, others: list) -> None:
    """Name the slot and publication, and note the REPLICA IDENTITY to put back later for tables that need FULL. One that
    another replication turned on already is noted here too: whichever of them is removed last puts it back.

    If `p` names a publication, an administrator made it: then nothing is created but the slot, and no table is changed."""
    if p.publication:
        found = replication.read_publication(conn, p.publication, schema, p.tables)
        if found is None:
            raise ValueError(f"There is no publication {p.publication}")
        if problems := checks.publication_problems(found, p.tables):       # it may have changed since the checks
            raise ValueError("; ".join(problems))
        p.slot, p.published = name, found.saved()
        return
    p.slot = p.publication = name
    known = {table: identity for other in others for table, identity in other.identities.items()}
    found = [describe_table(conn, schema, t) for t in p.tables]
    p.identities = {t.name: t.identity if t.needs_full else known[t.name] for t in found
                    if t.needs_full or (not t.keys and t.name in known)}


def prepare(conn, schema: str, p) -> None:
    """Turn on complete old rows where needed, then publish the tables. In this order: Postgres refuses updates to a
    published table it can't identify rows in, which would break the application. Notes the ids of what was published."""
    if p.ready_made:
        return
    for table in p.identities:
        replication.set_replica_identity(conn, schema, table, "FULL")
    replication.create_publication(conn, p.publication, schema, p.tables)
    p.published = replication.read_publication(conn, p.publication, schema, p.tables).saved()


def undo(settings, conn, p) -> None:
    """Remove the slot and publication, then put the table settings back (after the publication, as in prepare).
    Without a name, plan() never ran, so there is nothing to take back."""
    if not p.slot:
        return
    replication.drop(conn, p.slot, "" if p.ready_made else p.publication)
    for table, identity in p.identities.items():
        replication.restore_replica_identity(conn, settings.schema, table, identity)


def undo_sql(settings, p) -> list[str]:
    """Nothing, if pg2lake made the publication: then undo() does it."""
    return checks.undo_sql(settings.schema, p)


@contextmanager
def first_snapshot(settings, conn, p):
    """Create the slot. Its exported snapshot shows the database exactly at the slot's position. The tables are read by name, so
    those with these names must be the published ones, before and after."""
    with replication.create_slot(settings, p.slot) as (position, snapshot):
        _, clock = current_position(conn)
        con = connect_with_source(settings)
        try:
            adopt(con, snapshot)
            _check_first_copy(conn, settings.schema, p)
            yield position, clock, con
            _check_first_copy(conn, settings.schema, p)
        finally:
            con.close()


def _check_first_copy(conn, schema: str, p) -> None:
    """_check_publication while there is nothing yet that could be broken: the first copy has to be made again."""
    try:
        _check_publication(conn, schema, p)
    except LogBroken as error:
        raise ValueError(f"The tables or their publication were changed during the first copy: {error}. Try again") from None


# ---------------------------------------------------------------- reading

@contextmanager
def collecting(settings, p, wait_s: float = 2):
    """Nothing to do."""
    yield None


def readable(settings, p, until: int, deadline: float | None = None) -> int:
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
    if now.lost:
        raise LogBroken(now.why_lost)
    _check_ours(conn, p)
    _check_publication(conn, settings.schema, p)


def _check_publication(conn, schema: str, p) -> None:
    """Are the tables still the ones that were copied, and has the publication sent every change to them since? Two tables that swapped
    names, a table that was taken out and added again, or an option that was off for a while: none has to leave a trace in the log, but
    Postgres's catalog has other ids then."""
    now = replication.read_publication(conn, p.publication, schema, p.tables)
    if now is None:
        raise LogBroken(f"The publication {p.publication} is gone, so changes were lost")
    if not p.published:
        _find_ids(conn, p, now)
    saved = p.published
    if [now.id, now.version] != saved["publication"]:
        raise LogBroken(f"The publication {p.publication} was changed or made anew, so changes may have been lost")
    if gone := _gone(p, now):
        raise LogBroken(gone)
    for table in p.tables:
        table_id, entries = now.tables[table]
        if table_id != saved["tables"][table]["id"]:
            raise LogBroken(f"{table} is no longer the table that was copied, but another one with its name")
        if not set(entries) & set(saved["tables"][table]["entries"]):
            raise LogBroken(f"{table} was taken out of the publication {p.publication} and added again, so changes may have been lost")
    if now.filtered:
        raise LogBroken(f"The publication {p.publication} now leaves out rows or columns of {', '.join(sorted(now.filtered))}")


def _find_ids(conn, p, now: replication.Publication) -> None:
    """Fill in `published` for a plan from before it was saved for pg2lake's own publications. That named the tables in the order of
    the plan, and Postgres's catalog still shows which ones it named and in what order: so names that moved since are noticed.
    Not if one inherits from another: Postgres puts it right after that one, wherever the plan has it, so a swap can look like no swap."""
    if gone := _gone(p, now):
        raise LogBroken(gone)
    present = [now.tables[t][0] for t in p.tables]
    if below := replication.inheriting(conn, present):
        names = ", ".join(t for t in p.tables if now.tables[t][0] in below)
        raise LogBroken(f"This replication is from an older version of pg2lake, which didn't save the ids of its tables. {names} inherits from "
                        "another replicated table, so it can't be found out whether names were swapped since the first copy")
    # Without tables that inherit from ours, which Postgres adds by itself.
    first = [table_id for table_id in replication.first_tables(conn, p.publication) if table_id in present]
    if first != present:
        raise LogBroken(f"Since the first copy, names of the tables {', '.join(p.tables)} were swapped, or the publication {p.publication} was "
                        "changed, so changes may have been lost")
    p.published = now.saved()


def _gone(p, now: replication.Publication) -> str:
    """Which tables the publication no longer has under their names, as a reason to stop; "" if it has all."""
    gone = sorted(set(p.tables) - set(now.tables))
    return f"No longer published: {', '.join(gone)} (dropped, renamed, or removed from the publication {p.publication})" if gone else ""


def check_restart(settings, conn, p) -> None:
    """The slot has kept everything, or says that it hasn't."""
    check_log(settings, conn, p)


def _check_ours(conn, p) -> None:
    """The slot is only moved to positions that `p` was saved with before. If it is ahead of `p`, another copy of the project
    folder moved it, and the changes in between were never read here."""
    slot = replication.slot_status(conn, p.slot)
    if slot and p.is_behind(slot["confirmed"]):
        raise ReadElsewhere(f"Postgres's log was already read up to {lsn_to_str(slot['confirmed'])}, but this project only got to "
                            f"{lsn_to_str(p.position)}. Another copy of it has probably gone on from there, on another "
                            "computer or before a backup was put back. The changes in between can't be read here any more")


def check_table(conn, schema: str, p, table: str) -> None:
    """Does the table still have the primary key the copy is matched by or, if it is matched by complete rows, does Postgres
    still log those? What was logged before now is checked too, while reading (Relation.identity)."""
    now = describe_table(conn, schema, table)
    if p.keys[table]:
        if now.keys != p.keys[table]:
            was, is_now = (", ".join(p.columns[table][i][0] for i in keys) or "none" for keys in (p.keys[table], now.keys))
            raise LogBroken(f"The primary key of {table} changed: it was {was} and is now {is_now}")
    elif now.identity != "FULL":
        raise LogBroken(f"The REPLICA IDENTITY of {table} is no longer FULL, so Postgres doesn't log complete old rows "
                        "and changes can't be matched")


def read_round(settings, conn, p, until: int, limit: int | None = None):
    """Peek at the slot: reading doesn't move it, confirm() does. Whether another copy of the project moved it is checked
    afterwards, because that could happen just before the reading. So are the tables and their publication."""
    size = () if limit is None else (limit,)
    if not p.published:                                  # an older plan, of which no run has filled it in yet
        _check_publication(conn, settings.schema, p)
    ours = {table["id"]: name for name, table in p.published["tables"].items()}
    for lsn, raw in replication.read_round(conn, p.slot, p.publication, until, *size):
        if (message := _about_ours(ours, settings.schema, p.ready_made, decode_message(raw))) is not None:
            yield lsn, message, raw
    _check_ours(conn, p)
    _check_publication(conn, settings.schema, p)


def _about_ours(ours: dict[int, str], schema: str, ready_made: bool, message):
    """The message, or None if it is about tables that aren't replicated: an administrator's publication can have others too. In
    pg2lake's own there should be none, so their messages are passed on, and end in an error. `ours`: Postgres's id -> table.
    A table that had another name for a while is an error, also if that is the name of another replicated table: its rows would go to
    the wrong copy."""
    if isinstance(message, Relation):
        name = ours.get(message.id)
        if name and (message.schema, message.table) != (schema, name):
            raise LogBroken(f"{name} was renamed to {message.schema}.{message.table}, at least for a while")
        if not name and message.schema == schema and message.table in ours.values():
            raise LogBroken(f"{message.table} was replaced for a while by another table with its name")
        return message if name or not ready_made else None
    if isinstance(message, (Insert, Update, Delete)) and message.relation not in ours:
        return None
    if isinstance(message, Truncate):
        left = tuple(relation for relation in message.relations if relation in ours)
        return Truncate(left) if left else None
    return message


def decode(raw: bytes, description: bytes, operation: str):
    """The message in these bytes. Postgres's messages say themselves what they are."""
    return decode_message(raw)


def column_names(description: bytes) -> list[str]:
    """Not known: no description is saved for Postgres."""
    return []


def confirm(settings, conn, p, position: int) -> None:
    """Move the slot, so Postgres may delete the WAL before `position`."""
    replication.confirm(conn, p.slot, position)


def status(settings, conn, p) -> LogStatus:
    """The slot's state and the WAL kept for it."""
    slot = replication.slot_status(conn, p.slot)
    if not slot:
        return LogStatus(LogStatus.MISSING, None, why_lost=f"The replication slot {p.slot} is gone, so changes were lost")
    found = LogStatus(slot["wal_status"], slot["held_bytes"], slot["confirmed"] or 0)
    return replace(found, why_lost="Postgres removed WAL that was not read yet (max_slot_wal_keep_size)") if found.lost else found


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
        yield Present(position, make_conninfo(settings.dsn, options=options.strip()), snapshot=name)


def adopt(con, snapshot: str) -> None:
    """Begin a transaction that shows an exported snapshot. It has to be adopted before the transaction's first query."""
    con.execute("BEGIN")
    con.execute(f"SELECT * FROM postgres_query('src', 'SET TRANSACTION SNAPSHOT ''{snapshot}''')").fetchall()
