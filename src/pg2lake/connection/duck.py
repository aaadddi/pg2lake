"""DuckDB connection helpers.

Kept free of any import of `sources` or `config`: those modules depend on this one (to attach a
source, or to install the icu/mysql/postgres extensions), not the other way round.
"""

import duckdb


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
    """An in-memory DuckDB connection in UTC, the time zone every engine and source session here
    uses: date_trunc or a cast to date on a timestamptz depends on the session's time zone."""
    con = duckdb.connect()
    load_extension(con, "icu")
    con.execute("SET TimeZone = 'UTC'")
    return con


def connect_with_source(settings, read_only: bool = True) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB connection with the configured source attached as `src`
    (sources.attach picks the right extension and ATTACH ... TYPE for settings.kind)."""
    from .. import sources

    con = connect()
    sources.attach(con, settings, read_only=read_only)
    return con
