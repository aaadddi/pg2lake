"""Source databases pg2lake can read from.

One folder per kind (postgres/, mysql/ today) with everything that only concerns that database. The files next to them are
shared:

  logs.py       picks a kind's log module, for replication, and says what each has to provide
  changes.py    the changes as every log module gives them, and what is known about the source and its log
  connection_check.py   tests a connection before it is saved, for the interface
  network.py    can a server be reached at all?
  query.py      a query on a source and on its copies, for the Tables page
  column.py     one column of a table, for display

Each folder's source.py implements the same small contract, dispatched by `Settings.kind`. Nothing outside this package needs to know which kind it's
talking to: `export.py`, `presets.py`, the CLI and the UI all go through the functions below.

Each `<kind>/source.py` provides:
    LABEL                               display name, e.g. "Postgres"
    DEFAULT_PORT                        used when a DSN doesn't specify one
    build_dsn(url, password=None) -> str              normalise a URL / key=value string
    schema_in(url) -> str                              the schema a URL names, "" if it can't or doesn't
    identity(dsn, schema) -> (host, port, db)          db falls back to `schema` if the DSN has none
    describe(dsn, schema) -> str                       "user@host:port/db", for display
    without_password(dsn) -> str                       the same DSN, safe to write to disk
    public_url(dsn) -> (str, bool)                     the DSN as a URL without the password, and whether it had one
    redact(text, dsn) -> str                           remove the password from an error message
    list_schemas(settings) -> list[str]
    list_tables(settings) -> list[str]
    columns(settings, table) -> list[tuple[str, str]]
    table_stats(settings, table) -> dict               rows_estimate, total_bytes, table_bytes, index_bytes
    table_schema(settings, table) -> list[Column]       what a table looks like, in the database's own words
    all_table_stats(settings) -> dict                   table -> (rows_estimate or None, table_bytes)
    distinct_hint(settings, table) -> dict[str, int]    column -> approx distinct count, {} if unsupported
    impatient(settings, seconds) -> Settings            the same, but connecting gives up after that time, unless the user set one
    attach(con, settings, read_only=True) -> None       ATTACH this source onto a DuckDB connection as `src`

Adding a new kind means adding one folder here and one line in SOURCES; for replication also a log.py in it and a line in
logs.LOGS.
"""

from .column import Column
from .mysql import source as mysql_source
from .postgres import source as postgres_source

SOURCES = {
    "postgres": postgres_source,
    "mysql": mysql_source,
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


def impatient(settings, seconds: int):
    return get(settings.kind).impatient(settings, seconds)


def attach(con, settings, read_only: bool = True) -> None:
    get(settings.kind).attach(con, settings, read_only=read_only)
