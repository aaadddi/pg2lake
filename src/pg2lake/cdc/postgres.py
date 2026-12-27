"""The Postgres side of CDC: what replication needs, the publication and slot, and reading the WAL.

The WAL is read with SQL functions over a normal connection (pg_logical_slot_peek_binary_changes).
Peeking doesn't move the slot: that is a separate step, done once the changes are safely stored.
"""

import json
import os
import threading
import uuid
from contextlib import contextmanager
from dataclasses import dataclass

import psycopg
from psycopg import sql
from psycopg.pq import Format

from .pgoutput import lsn_to_int, lsn_to_str

LOCK_WAIT_S = 5              # for changing a table's REPLICA IDENTITY
ROUND_CHANGES = 100_000      # changes per round; a round always ends at the end of a transaction


# ---------------------------------------------------------------- values

def _array(oid: int):
    """Array text ('{1,NULL}') -> the JSON text the snapshot stores ('[1,null]')."""
    from psycopg.adapt import Transformer

    load = Transformer().get_loader(oid, Format.TEXT).load
    return lambda v: json.dumps(load(v.encode()), ensure_ascii=False, separators=(",", ":"))


def _inet(v: str) -> str:
    """Add the network size Postgres leaves out for a single address."""
    return v if "/" in v else v + ("/128" if ":" in v else "/32")


# Type name -> how its WAL text becomes the text DuckDB casts to the copy's type (None: unchanged).
# Only types checked to give exactly the value the snapshot stores (tests/test_cdc_postgres.py).
CONVERTERS = {
    **dict.fromkeys(["int2", "int4", "int8", "numeric", "float4", "float8", "bool", "text", "varchar", "name",
                     "uuid", "json", "jsonb", "bytea", "date", "timestamp", "timestamptz", "time", "timetz", "cidr",
                     "macaddr", "bit"]),
    "bpchar": lambda v: v.rstrip(" "),
    "inet": _inet,
}
ARRAYS = {"_int2", "_int4", "_int8", "_text", "_varchar", "_bool"}
# Two different keys must never become equal in the copy, so types that can round are not used as keys.
INEXACT_KEYS = {"float4", "float8"}


def converter(type_name: str, oid: int):
    """The function for one column's values, or None to use them as they are."""
    return _array(oid) if type_name in ARRAYS else CONVERTERS.get(type_name)


# ---------------------------------------------------------------- connection and checks

@contextmanager
def connect(settings):
    """An autocommit connection whose value formats are the ones CONVERTERS expects."""
    with psycopg.connect(settings.dsn, autocommit=True) as conn:
        for name, value in (("timezone", "UTC"), ("datestyle", "ISO, YMD"), ("bytea_output", "hex"),
                            ("extra_float_digits", "1"), ("statement_timeout", "0")):
            conn.execute("SELECT set_config(%s, %s, false)", (name, value))
        yield conn


@dataclass
class Check:
    """One requirement: is it met, and if not, what to do."""
    name: str
    ok: bool
    detail: str


@dataclass
class Table:
    """A table as replication sees it.

    keys        positions of the primary key columns; empty if complete rows are compared, because there is no
                key or it isn't stored exactly
    problems    why it can't be replicated (empty: it can)
    needs_full  Postgres has to be told to write complete old rows to its log (REPLICA IDENTITY FULL)
    identity    the current REPLICA IDENTITY, as written in ALTER TABLE, to put it back later
    """
    name: str
    columns: list[tuple[str, int, int]]
    types: list[str]             # internal type names (int4, _text; "enum" for any enum)
    keys: list[int]
    problems: list[str]
    needs_full: bool = False
    identity: str = "DEFAULT"


def describe_table(conn, schema: str, table: str) -> Table:
    """Read a table's columns and key, and why it can't be replicated, if so."""
    row = conn.execute(
        "SELECT c.oid, c.relkind::text, c.relpersistence::text, c.relreplident::text, row_security_active(c.oid), "
        "       pg_has_role(c.relowner, 'USAGE') "
        "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s AND c.relname = %s",
        (schema, table)).fetchone()
    if row is None:
        return Table(table, [], [], [], ["not found"])
    oid, kind, persistence, identity, rls, owner = row
    cols = conn.execute(
        "SELECT a.attname, a.atttypid::int8, a.atttypmod, CASE t.typtype WHEN 'e' THEN 'enum' ELSE t.typname END, "
        "       t.typtype::text, a.attgenerated <> '', "
        "       array_position((SELECT indkey::int2[] FROM pg_index WHERE indrelid = a.attrelid AND indisprimary), a.attnum) "
        "FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid "
        "WHERE a.attrelid = %s AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum", (oid,)).fetchall()
    keys = [i for i, c in enumerate(cols) if c[6] is not None]
    if any(not _exact_key(cols[i][3], cols[i][2]) for i in keys):
        keys = []
    problems = []
    if kind != "r":
        problems.append("partitioned tables are not supported yet" if kind == "p" else "not an ordinary table")
    if persistence != "p":
        problems.append("unlogged and temporary tables are not in the WAL")
    if rls:
        problems.append("row-level security hides rows from this user")
    if not owner:
        problems.append("this user doesn't own the table, so it can't publish it")
    if not keys and any(c[0].lower() == "file_row_number" for c in cols):
        problems.append("it has no usable primary key, and a column named file_row_number, which pg2lake needs itself")
    for name, _, _, typ, typtype, generated, _ in cols:
        if generated:
            problems.append(f"column {name} is generated")
        elif typtype not in "be" or (typ != "enum" and typ not in CONVERTERS and typ not in ARRAYS):
            problems.append(f"column {name} has type {typ}, which can't be replicated exactly yet")
    needs_full = identity != "f" and (not keys or identity != "d")
    return Table(table, [(c[0], c[1], c[2]) for c in cols], [c[3] for c in cols], keys, problems, needs_full,
                 _identity_clause(conn, oid, identity))


def _identity_clause(conn, oid: int, identity: str) -> str:
    """A table's REPLICA IDENTITY (pg_class.relreplident) the way ALTER TABLE takes it."""
    if identity != "i":
        return {"d": "DEFAULT", "f": "FULL", "n": "NOTHING"}[identity]
    index = conn.execute("SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
                         "WHERE i.indrelid = %s AND i.indisreplident", (oid,)).fetchone()
    return "USING INDEX " + sql.Identifier(index[0]).as_string(conn) if index else "DEFAULT"


def _exact_key(type_name: str, typmod: int) -> bool:
    """Can two different key values never become equal in the copy?"""
    return type_name not in INEXACT_KEYS and type_name not in ARRAYS and (type_name != "numeric" or _exact(typmod))


def _exact(typmod: int) -> bool:
    """numeric(p, s) with p <= 38 is a decimal in the copy; anything else is a double."""
    return typmod >= 4 and ((typmod - 4) >> 16) <= 38


def check(conn, schema: str, tables: list[str]) -> list[Check]:
    """Everything CDC needs, each with what to do about it. Reads only."""
    show = dict(conn.execute("SELECT name, setting FROM pg_settings WHERE name IN "
                             "('wal_level', 'max_replication_slots', 'server_version_num')").fetchall())
    used = conn.execute("SELECT COUNT(*) FROM pg_replication_slots").fetchone()[0]
    role = conn.execute(
        "SELECT rolsuper OR rolreplication OR COALESCE((SELECT pg_has_role(current_user, r.oid, 'MEMBER') "
        "  FROM pg_roles r WHERE r.rolname = 'rds_replication'), false), "
        "has_database_privilege(current_database(), 'CREATE'), current_user FROM pg_roles WHERE rolname = current_user"
    ).fetchone()
    version, slots = int(show["server_version_num"]), int(show["max_replication_slots"])
    out = [
        Check("Postgres version", version >= 120000, f"{version // 10000} (12 or later is needed)"),
        Check("wal_level", show["wal_level"] == "logical", show["wal_level"] + (
            "" if show["wal_level"] == "logical" else
            "; needs logical. Run ALTER SYSTEM SET wal_level = 'logical' and restart Postgres "
            "(on a managed service, change its parameter)")),
        Check("replication slots", used < slots, f"{used} of {slots} used"),
        Check("replication role", role[0], f"{role[2]} {'may' if role[0] else 'may not'} replicate" + (
            "" if role[0] else f'; run ALTER ROLE "{role[2]}" REPLICATION')),
        Check("create publication", role[1], f"{role[2]} {'has' if role[1] else 'lacks'} CREATE on this database"),
    ]
    for t in tables:
        d = describe_table(conn, schema, t)
        out.append(Check(f"table {t}", not d.problems, "; ".join(d.problems) or
                         _describe_matching(d)))
    return out


def _describe_matching(table: Table) -> str:
    """How the rows of a table that can be replicated are recognised in the copy."""
    how = ("key: " + ", ".join(table.columns[i][0] for i in table.keys) if table.keys else
           "no usable primary key, so complete rows are compared")
    return how + ("; setup turns on REPLICA IDENTITY FULL" if table.needs_full else "")


# ---------------------------------------------------------------- replica identity, publication and slot

def set_replica_identity(conn, schema: str, table: str, clause: str) -> None:
    """Set what Postgres writes to its log about the old version of a changed row. `clause` comes from Table.identity
    or is FULL. Only a setting: no rows change. Gives up after a few seconds rather than make the application's
    queries wait behind a long transaction."""
    conn.execute(sql.SQL("SET lock_timeout = {}").format(f"{LOCK_WAIT_S}s"))
    try:
        conn.execute(sql.SQL("ALTER TABLE {} REPLICA IDENTITY ").format(sql.Identifier(schema, table)) + sql.SQL(clause))
    except psycopg.errors.LockNotAvailable:
        raise ValueError(f"Table {table} is in use by a long transaction, so its REPLICA IDENTITY can't be changed "
                         "right now. Try again when that has finished.") from None
    finally:
        conn.execute("SET lock_timeout = 0")


def restore_replica_identity(conn, schema: str, table: str, clause: str) -> None:
    """Put back the setting from before replication, unless the table is gone or someone changed it since. Also not while
    another publication has the table, such as another replication's: Postgres would then refuse the application's updates."""
    shared = conn.execute("SELECT 1 FROM pg_publication_tables WHERE schemaname = %s AND tablename = %s LIMIT 1",
                          (schema, table)).fetchone()
    if not shared and describe_table(conn, schema, table).identity == "FULL":
        set_replica_identity(conn, schema, table, clause)


def create_publication(conn, name: str, schema: str, tables: list[str]) -> None:
    """Tell Postgres which tables' changes to send."""
    conn.execute(sql.SQL("CREATE PUBLICATION {} FOR TABLE {}").format(
        sql.Identifier(name), sql.SQL(", ").join(sql.Identifier(schema, t) for t in tables)))


@contextmanager
def create_slot(settings, slot: str):
    """Create the slot; yields (position, snapshot name). The snapshot shows the database exactly at
    that position and can be used until the block ends."""
    with psycopg.connect(settings.dsn, autocommit=True, replication="database") as conn:
        conn.execute("SET idle_in_transaction_session_timeout = 0")      # it sits idle while tables are copied
        row = conn.execute(sql.SQL("CREATE_REPLICATION_SLOT {} LOGICAL pgoutput EXPORT_SNAPSHOT").format(
            sql.Identifier(slot))).fetchone()
        yield lsn_to_int(row[1]), row[2]


class TooSlow(Exception):
    """Postgres didn't answer in the time given. The message says what it was waiting for."""


@contextmanager
def table_lock(settings, table: str, timeout_s: float):
    """Keep a table from being emptied, changed or dropped. Reads and writes go on."""
    with psycopg.connect(settings.dsn) as conn:
        _lock_table(conn, settings.schema, table, timeout_s)
        yield


def _lock_table(conn, schema: str, table: str, timeout_s: float) -> None:
    """Take the lock that a SELECT takes, for the rest of the transaction."""
    conn.execute("SELECT set_config('lock_timeout', %s, true), set_config('idle_in_transaction_session_timeout', '0', true)",
                 (str(max(1, int(timeout_s * 1000))),))
    try:
        conn.execute(sql.SQL("LOCK TABLE {} IN ACCESS SHARE MODE").format(sql.Identifier(schema, table)))
    except psycopg.errors.LockNotAvailable:
        raise TooSlow(f"another session is changing the table {table}, such as with ALTER TABLE or TRUNCATE") from None


@contextmanager
def temporary_slot(settings, timeout_s: float):
    """(position, snapshot name) of this moment, like create_slot, from a slot that disappears when the block ends.
    Postgres first waits for transactions that are writing to end, in every database of the server."""
    with psycopg.connect(settings.dsn, autocommit=True, replication="database") as conn:
        conn.execute("SET idle_in_transaction_session_timeout = 0")
        conn.execute("SET statement_timeout = 0")
        # The time limits of Postgres's settings don't apply to this command.
        timer = threading.Timer(timeout_s, _cancel, [conn])
        timer.daemon = True
        timer.start()
        try:
            row = conn.execute(sql.SQL("CREATE_REPLICATION_SLOT {} TEMPORARY LOGICAL pgoutput EXPORT_SNAPSHOT").format(
                sql.Identifier(f"pg2lake_verify_{os.getpid()}_{uuid.uuid4().hex[:8]}"))).fetchone()
        except psycopg.errors.QueryCanceled:
            raise TooSlow("another session has had a transaction with changes open all this time") from None
        except psycopg.errors.ConfigurationLimitExceeded:
            raise ValueError("Postgres has no free replication slot, and verify needs one for a moment. Remove an unused "
                             "one, or raise max_replication_slots") from None
        finally:
            timer.cancel()
        yield lsn_to_int(row[1]), row[2]


def _cancel(conn) -> None:
    """Stop a connection's running command. It may just have ended."""
    try:
        conn.cancel_safe(timeout=5)
    except psycopg.Error:
        pass


@contextmanager
def hold_snapshot(settings, snapshot: str, table: str):
    """Keep an exported snapshot usable, and the table locked as in table_lock, until the block ends. Yields the name to
    adopt it by, which other sessions can use as often as they like."""
    with psycopg.connect(settings.dsn) as conn:
        conn.isolation_level, conn.read_only = psycopg.IsolationLevel.REPEATABLE_READ, True
        conn.execute(sql.SQL("SET TRANSACTION SNAPSHOT {}").format(snapshot))
        _lock_table(conn, settings.schema, table, LOCK_WAIT_S * 1.0)
        name = conn.execute("SELECT pg_export_snapshot()").fetchone()[0]
        conn.execute("SET LOCAL statement_timeout = 0")
        yield name


def drop(conn, slot: str, publication: str) -> None:
    """Remove the slot and the publication; either may already be gone."""
    conn.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = %s", (slot,))
    conn.execute(sql.SQL("DROP PUBLICATION IF EXISTS {}").format(sql.Identifier(publication)))


def slot_status(conn, slot: str) -> dict | None:
    """confirmed (position), held_bytes (WAL Postgres keeps because of this slot), wal_status; None if
    the slot doesn't exist."""
    row = conn.execute(
        "SELECT confirmed_flush_lsn::text, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::int8, "
        "       to_jsonb(s)->>'wal_status', active FROM pg_replication_slots s WHERE slot_name = %s", (slot,)).fetchone()
    return row and {"confirmed": lsn_to_int(row[0]) if row[0] else 0, "held_bytes": row[1] or 0,
                    "wal_status": row[2] or "reserved", "active": row[3]}


def published(conn, publication: str, schema: str) -> set[str]:
    """The tables of this schema that the publication holds."""
    return {r[0] for r in conn.execute("SELECT tablename FROM pg_publication_tables WHERE pubname = %s "
                                       "AND schemaname = %s", (publication, schema))}


def current_position(conn) -> tuple[int, float]:
    """(log position, Postgres's clock in seconds since 1970): every commit up to the position is on disk."""
    position, clock = conn.execute(
        "SELECT pg_current_wal_flush_lsn()::text, extract(epoch FROM clock_timestamp())::float8").fetchone()
    return lsn_to_int(position), clock


def read_round(conn, slot: str, publication: str, upto: int, limit: int = ROUND_CHANGES):
    """(position, raw message) of the next whole transactions, up to position `upto`. Doesn't move the slot."""
    with conn.cursor() as cur:
        for lsn, data in cur.stream(
                "SELECT (lsn - '0/0'::pg_lsn)::int8, data FROM pg_logical_slot_peek_binary_changes(%s, %s::pg_lsn, %s, "
                "'proto_version', '1', 'publication_names', %s)",
                (slot, lsn_to_str(upto), limit, publication), binary=True):
            yield lsn, data


def confirm(conn, slot: str, position: int) -> None:
    """Tell Postgres that everything before `position` is stored, so it may delete that WAL."""
    conn.execute("SELECT pg_replication_slot_advance(slot_name, %s::pg_lsn) FROM pg_replication_slots "
                 "WHERE slot_name = %s AND confirmed_flush_lsn < %s::pg_lsn",
                 (lsn_to_str(position), slot, lsn_to_str(position)))
