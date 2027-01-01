"""Postgres as a pg2lake source: connection, introspection (psycopg) and the DuckDB attach
used to read data for export (postgres_scanner).

Introspection runs over a direct psycopg connection, not through DuckDB, because it needs
Postgres's own system catalog (`pg_total_relation_size`, `pg_partition_tree`) for exact,
partition-aware byte sizes that DuckDB's postgres_scanner doesn't expose.
"""

import re
from contextlib import contextmanager
from dataclasses import replace
from urllib.parse import quote, urlencode

import duckdb
import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from ..column import Column

LABEL = "Postgres"
DEFAULT_PORT = 5432


def impatient(settings, seconds: int):
    """The same settings, for a question that gives up if the server doesn't let us in within `seconds`. One that the user set stays."""
    if "connect_timeout" in conninfo_to_dict(settings.dsn):          # not by looking in the text: a password can contain anything
        return settings
    return replace(settings, dsn=f"{settings.dsn} connect_timeout={seconds}")


def build_dsn(url: str, password: str | None = None) -> str:
    """Any libpq connection (postgresql://user:pw@host/db?sslmode=require, or "host=... dbname=...")
    as one normalised key=value string. `password`, when given, replaces the one in the URL, so it
    can be passed separately and needs no percent-encoding."""
    url = url.strip()
    if not url:
        raise ValueError("Empty Postgres URL. Expected e.g. postgresql://user@host:5432/dbname")
    try:
        parts = conninfo_to_dict(url)
    except psycopg.ProgrammingError:
        # libpq's message can quote part of the URL, which may be the password: don't repeat it.
        raise ValueError("Not a valid Postgres URL. Expected postgresql://user:password@host:5432/dbname; "
                         "special characters in the password must be percent-encoded, or pass the "
                         "password separately.") from None
    if password:
        parts["password"] = password
    return make_conninfo("", **parts)


def schema_in(url: str) -> str:
    """Always "": a Postgres URL names a database, and the schema inside it is given separately."""
    return ""


def identity(dsn: str, schema: str) -> tuple[str, str, str]:
    """(host, port, dbname) a DSN points at, with libpq's defaults filled in."""
    import os

    d = conninfo_to_dict(dsn)
    host = d.get("host") or d.get("hostaddr") or os.environ.get("PGHOST", "localhost")
    host = "localhost" if host in ("127.0.0.1", "::1") else host
    user = d.get("user") or os.environ.get("PGUSER", "")
    return str(host), str(d.get("port") or os.environ.get("PGPORT", DEFAULT_PORT)), \
        str(d.get("dbname") or os.environ.get("PGDATABASE") or user or "postgres")


def describe(dsn: str, schema: str) -> str:
    """The connection for display: user@host:port/dbname, never the password."""
    host, port, db = identity(dsn, schema)
    user = conninfo_to_dict(dsn).get("user")
    return f"{f'{user}@' if user else ''}{host}:{port}/{db}"


def without_password(dsn: str) -> str:
    """The DSN with every secret left out, so it can be saved."""
    return make_conninfo("", **{k: v for k, v in conninfo_to_dict(dsn).items() if k not in ("password", "sslpassword")})


def public_url(dsn: str) -> tuple[str, bool]:
    """The DSN as a URL that can be shown, and whether a password was left out."""
    d = conninfo_to_dict(dsn)
    host = str(d.get("host") or "localhost")
    user = f"{quote(str(d['user']), safe='')}@" if d.get("user") else ""
    extra = {k: d[k] for k in ("sslmode", "sslrootcert") if d.get(k)}
    return (f"postgresql://{user}{f'[{host}]' if ':' in host else quote(host, safe='')}:{d.get('port') or DEFAULT_PORT}/"
            f"{quote(str(d.get('dbname') or ''), safe='')}{'?' + urlencode(extra) if extra else ''}"), bool(d.get("password"))


def redact(text: str, dsn: str) -> str:
    """Remove the DSN's password from a message (DuckDB's connection errors quote the whole DSN)."""
    text = re.sub(r"password\s*=\s*('(?:[^'\\]|\\.)*'|\S+)", "password=•••", text)
    pw = conninfo_to_dict(dsn).get("password")
    return text.replace(str(pw), "•••") if pw and len(str(pw)) >= 4 else text


@contextmanager
def connect(settings, read_only: bool = True, timeout_s: int = 120):
    """A psycopg connection, read-only by default, with a statement timeout.

    Used as a context manager. Anything left open is rolled back on exit, so a query can never
    change Postgres through this connection.
    """
    conn = psycopg.connect(settings.dsn, autocommit=False)
    try:
        conn.read_only = read_only
        with conn.cursor() as cur:
            cur.execute(f"SET statement_timeout = {int(timeout_s * 1000)}")
            cur.execute("SET TIME ZONE 'UTC'")   # like every other engine here (duck.connect)
            cur.execute("SET datestyle TO 'ISO'")    # how dates are written. How a query's own dates are read stays as it is
            # Unqualified table names mean the configured schema, as they do in every copy.
            cur.execute("SELECT set_config('search_path', quote_ident(%s) || ', public', false)",
                        (settings.schema,))
        yield conn
    finally:
        conn.rollback()
        conn.close()


def list_schemas(settings) -> list[str]:
    """Schemas that hold at least one table this user can see (no system schemas), sorted."""
    with connect(settings) as conn:
        return schemas(conn)


def schemas(conn) -> list[str]:
    """The same, on an open connection."""
    return [r[0] for r in conn.execute("SELECT DISTINCT table_schema FROM information_schema.tables WHERE table_type = 'BASE TABLE' "
                                       "AND table_schema NOT IN ('pg_catalog', 'information_schema') ORDER BY 1")]


def list_tables(settings) -> list[str]:
    """Names of the ordinary tables in the configured schema (no views), sorted."""
    with connect(settings) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = %s AND table_type = 'BASE TABLE' ORDER BY 1",
            (settings.schema,),
        )
        return [r[0] for r in cur.fetchall()]


def columns(settings, table: str) -> list[tuple[str, str]]:
    """[(column_name, data_type), ...] in table order."""
    with connect(settings) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
            (settings.schema, table),
        )
        cols = cur.fetchall()
    if not cols:
        raise ValueError(f"Table {settings.schema}.{table} not found in Postgres")
    return cols


def table_stats(settings, table: str) -> dict:
    """Row estimate and on-disk size (table + indexes + TOAST)."""
    with connect(settings) as conn, conn.cursor() as cur:
        cur.execute(
            # A partitioned table holds nothing itself: add up its leaf partitions.
            "WITH t AS (SELECT c.oid, c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "           WHERE n.nspname = %s AND c.relname = %s), "
            "parts AS (SELECT oid FROM t WHERE relkind <> 'p' "
            "          UNION ALL SELECT p.relid FROM t, pg_partition_tree(t.oid) p WHERE t.relkind = 'p' AND p.isleaf) "
            "SELECT SUM(GREATEST(c.reltuples, 0))::bigint, SUM(pg_total_relation_size(c.oid))::bigint, "
            "       SUM(pg_relation_size(c.oid))::bigint, SUM(pg_indexes_size(c.oid))::bigint "
            "FROM parts JOIN pg_class c ON c.oid = parts.oid HAVING COUNT(*) > 0",
            (settings.schema, table),
        )
        row = cur.fetchone()
    if row is None:
        raise ValueError(f"Table {settings.schema}.{table} not found in Postgres")
    est_rows, total, heap, indexes = row
    return {
        "rows_estimate": max(est_rows, 0),
        "total_bytes": total,
        "table_bytes": heap,
        "index_bytes": indexes,
    }


def table_schema(settings, table: str) -> list[Column]:
    """The columns in table order, with their full types, such as numeric(12,2)."""
    with connect(settings) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT a.attname, format_type(a.atttypid, a.atttypmod), NOT a.attnotnull, "
            "       EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary "
            "               AND a.attnum = ANY((i.indkey::int2[])[0:i.indnkeyatts - 1])) "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_attribute a ON a.attrelid = c.oid "
            "WHERE n.nspname = %s AND c.relname = %s AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum",
            (settings.schema, table))
        return [Column(*row) for row in cur.fetchall()]


def all_table_stats(settings) -> dict[str, tuple[int | None, int]]:
    """Every table's (row estimate, bytes without indexes). The estimate is None if Postgres never made one. Partitions
    are added up."""
    with connect(settings) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT c.relname, CASE WHEN min(p.reltuples) < 0 THEN NULL ELSE sum(p.reltuples)::bigint END, "
            "       coalesce(sum(pg_relation_size(p.oid)), 0)::bigint "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "LEFT JOIN LATERAL (SELECT c.oid WHERE c.relkind = 'r' UNION ALL "
            "                   SELECT t.relid FROM pg_partition_tree(c.oid) t WHERE c.relkind = 'p' AND t.isleaf) leaf ON true "
            "LEFT JOIN pg_class p ON p.oid = leaf.oid "
            "WHERE n.nspname = %s AND c.relkind IN ('r', 'p') GROUP BY c.oid, c.relname", (settings.schema,))
        return {name: (rows, size) for name, rows, size in cur.fetchall()}


def distinct_hint(settings, table: str) -> dict[str, int]:
    """column -> approx distinct values, from Postgres's own planner statistics (pg_stats).

    Used to pick a good GROUP BY column for auto-generated example queries: one with a handful
    of distinct values, not one that's effectively an id.
    """
    with connect(settings) as conn, conn.cursor() as cur:
        cur.execute("SELECT attname, n_distinct FROM pg_stats WHERE schemaname = %s AND tablename = %s",
                    (settings.schema, table))
        return dict(cur.fetchall())


def attach(con: duckdb.DuckDBPyConnection, settings, read_only: bool = True) -> None:
    """ATTACH this Postgres database onto `con` as `src` (DuckDB's postgres_scanner)."""
    from ...connection.duck import load_extension

    load_extension(con, "postgres")
    mode = ", READ_ONLY" if read_only else ""
    try:
        con.execute("ATTACH '" + settings.dsn.replace("'", "''") + f"' AS src (TYPE postgres{mode})")
    except duckdb.Error as e:
        # DuckDB quotes the whole connection string, password included, in its error.
        raise ConnectionError(redact(str(e), settings.dsn)) from None
