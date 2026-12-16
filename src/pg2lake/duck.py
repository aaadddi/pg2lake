"""DuckDB connection helpers."""

import duckdb

from .config import redact


def load_extension(con: duckdb.DuckDBPyConnection, name: str) -> None:
    """Load a DuckDB extension, installing it on first use.

    If the `duckdb-extensions` pip packages are installed (useful offline / in CI),
    they are used instead of downloading from extensions.duckdb.org.
    """
    try:
        con.load_extension(name)
        return
    except duckdb.Error:
        pass
    try:
        import duckdb_extensions  # optional

        duckdb_extensions.import_extension("postgres_scanner" if name == "postgres" else name)
    except Exception:
        con.install_extension(name)
    con.load_extension(name)


def connect() -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB connection in UTC, the time zone every engine and Postgres session here
    uses: date_trunc or a cast to date on a timestamptz depends on the session's time zone."""
    con = duckdb.connect()
    load_extension(con, "icu")
    con.execute("SET TimeZone = 'UTC'")
    return con


def connect_with_postgres(pg_dsn: str, read_only: bool = True) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB connection with Postgres attached as `pg`."""
    con = connect()
    load_extension(con, "postgres")
    mode = ", READ_ONLY" if read_only else ""
    try:
        con.execute("ATTACH '" + pg_dsn.replace("'", "''") + f"' AS pg (TYPE postgres{mode})")
    except duckdb.Error as e:
        # DuckDB quotes the whole connection string, password included, in its error.
        raise ConnectionError(redact(str(e), pg_dsn)) from None
    return con
