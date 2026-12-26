"""Source databases pg2lake can read from.

One module per kind (postgres.py, mysql.py today), each implementing the same small contract,
dispatched by `Settings.kind`. Nothing outside this package needs to know which kind it's
talking to: `export.py`, `presets.py`, the CLI and the UI all go through the functions below.

Each `<kind>.py` module provides:
    LABEL                               display name, e.g. "Postgres"
    DEFAULT_PORT                        used when a DSN doesn't specify one
    build_dsn(url, password=None) -> str              normalise a URL / key=value string
    schema_in(url) -> str                              the schema a URL names, "" if it can't or doesn't
    identity(dsn, schema) -> (host, port, db)          db falls back to `schema` if the DSN has none
    describe(dsn, schema) -> str                       "user@host:port/db", for display
    without_password(dsn) -> str                       the same DSN, safe to write to disk
    redact(text, dsn) -> str                           remove the password from an error message
    list_schemas(settings) -> list[str]
    list_tables(settings) -> list[str]
    columns(settings, table) -> list[tuple[str, str]]
    table_stats(settings, table) -> dict               rows_estimate, total_bytes, table_bytes, index_bytes
    table_schema(settings, table) -> list[Column]       what a table looks like, in the database's own words
    all_table_stats(settings) -> dict                   table -> (rows_estimate or None, table_bytes)
    distinct_hint(settings, table) -> dict[str, int]    column -> approx distinct count, {} if unsupported
    attach(con, settings, read_only=True) -> None       ATTACH this source onto a DuckDB connection as `src`

Adding a new kind means adding one module here and one line in SOURCES; nothing else changes.
"""

from . import mysql, postgres
from .column import Column

SOURCES = {
    "postgres": postgres,
    "mysql": mysql,
}

LABELS = {kind: mod.LABEL for kind, mod in SOURCES.items()}


def get(kind: str):
    """The module that implements `kind`, or a clear error naming the ones that exist."""
    try:
        return SOURCES[kind]
    except KeyError:
        raise ValueError(f"Unknown source kind {kind!r}. Pick one of: {', '.join(SOURCES)}") from None


def list_schemas(settings) -> list[str]:
    return get(settings.kind).list_schemas(settings)


def list_tables(settings) -> list[str]:
    return get(settings.kind).list_tables(settings)


def columns(settings, table: str) -> list[tuple[str, str]]:
    return get(settings.kind).columns(settings, table)


def table_stats(settings, table: str) -> dict:
    return get(settings.kind).table_stats(settings, table)


def table_schema(settings, table: str) -> list[Column]:
    return get(settings.kind).table_schema(settings, table)


def all_table_stats(settings) -> dict[str, tuple[int | None, int]]:
    return get(settings.kind).all_table_stats(settings)


def distinct_hint(settings, table: str) -> dict[str, int]:
    return get(settings.kind).distinct_hint(settings, table)


def attach(con, settings, read_only: bool = True) -> None:
    get(settings.kind).attach(con, settings, read_only=read_only)
