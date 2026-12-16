"""Talking to Postgres directly (psycopg), so Postgres runs the queries itself."""

from contextlib import contextmanager

import psycopg

from .config import Settings


@contextmanager
def connect(settings: Settings, read_only: bool = True, timeout_s: int = 120):
    """A psycopg connection, read-only by default, with a statement timeout.

    Used as a context manager. Anything left open is rolled back on exit, so a query can never
    change Postgres through this connection.
    """
    conn = psycopg.connect(settings.pg_dsn, autocommit=False)
    try:
        conn.read_only = read_only
        with conn.cursor() as cur:
            cur.execute(f"SET statement_timeout = {int(timeout_s * 1000)}")
            cur.execute("SET TIME ZONE 'UTC'")   # like every other engine here (duck.connect)
            # Unqualified table names mean the configured schema, as they do in every copy.
            cur.execute("SELECT set_config('search_path', quote_ident(%s) || ', public', false)",
                        (settings.pg_schema,))
        yield conn
    finally:
        conn.rollback()
        conn.close()


def list_schemas(settings: Settings) -> list[str]:
    """Schemas that hold at least one table this user can see (no system schemas), sorted."""
    with connect(settings) as conn, conn.cursor() as cur:
        cur.execute("SELECT DISTINCT table_schema FROM information_schema.tables WHERE table_type = 'BASE TABLE' "
                    "AND table_schema NOT IN ('pg_catalog', 'information_schema') ORDER BY 1")
        return [r[0] for r in cur.fetchall()]


def list_tables(settings: Settings) -> list[str]:
    """Names of the ordinary tables in the configured schema (no views), sorted."""
    with connect(settings) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = %s AND table_type = 'BASE TABLE' ORDER BY 1",
            (settings.pg_schema,),
        )
        return [r[0] for r in cur.fetchall()]


def columns(settings: Settings, table: str) -> list[tuple[str, str]]:
    """[(column_name, data_type), ...] in table order."""
    with connect(settings) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
            (settings.pg_schema, table),
        )
        cols = cur.fetchall()
    if not cols:
        raise ValueError(f"Table {settings.pg_schema}.{table} not found in Postgres")
    return cols


def table_stats(settings: Settings, table: str) -> dict:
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
            (settings.pg_schema, table),
        )
        row = cur.fetchone()
    if row is None:
        raise ValueError(f"Table {settings.pg_schema}.{table} not found in Postgres")
    est_rows, total, heap, indexes = row
    return {
        "rows_estimate": max(est_rows, 0),
        "total_bytes": total,
        "table_bytes": heap,
        "index_bytes": indexes,
    }
