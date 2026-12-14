"""DuckDB connection helpers."""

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


def connect_with_postgres(pg_dsn: str, read_only: bool = True) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB connection with Postgres attached as `pg`."""
    con = duckdb.connect()
    load_extension(con, "postgres")
    mode = ", READ_ONLY" if read_only else ""
    con.execute(f"ATTACH '{pg_dsn}' AS pg (TYPE postgres{mode})")
    return con
