"""MySQL (and MariaDB) as a pg2lake source: connection, introspection and data reading, all
through DuckDB's `mysql_scanner` extension, attached as `src`.

Unlike Postgres (sources/postgres.py), this needs no separate native client library: once
attached, DuckDB exposes the server's own `information_schema` as `src.information_schema.*`,
with each MySQL database showing up as a schema (`src.<database>.<table>`) - the same shape
as Postgres's `src.<schema>.<table>`, so export.py doesn't need to special-case either kind.

A MySQL DSN here never names a database: attaching the whole server (not one database) is what
makes every database visible as a schema. `Settings.schema` is the chosen database name, used
to filter introspection queries and to qualify table references, exactly like a Postgres schema.
"""

import re
from contextlib import contextmanager

import duckdb

from ..duck import connect as duckdb_connect
from ..duck import load_extension

LABEL = "MySQL"
DEFAULT_PORT = 3306
# Databases MySQL creates for itself: never real user tables.
_SYSTEM_SCHEMAS = ("information_schema", "performance_schema", "mysql", "sys")


def _parse(dsn_or_url: str) -> dict[str, str]:
    """A MySQL DSN as a dict: either "mysql://user:pass@host:port" or "host=... user=... ...".

    Deliberately small and separate from Postgres's libpq parsing (sources/postgres.py):
    MySQL DSNs here never carry a database (see module docstring), so there's no dbname/percent-
    encoding complexity to mirror.
    """
    dsn_or_url = dsn_or_url.strip()
    if not dsn_or_url:
        raise ValueError("Empty MySQL URL. Expected e.g. mysql://user@host:3306")
    if "://" in dsn_or_url:
        m = re.match(r"^\w+://(?:([^:@/]+)(?::([^@/]*))?@)?([^:/?]+)(?::(\d+))?/?.*$", dsn_or_url)
        if not m:
            raise ValueError(f"Not a valid MySQL URL: {dsn_or_url!r}. Expected mysql://user:password@host:3306")
        user, password, host, port = m.groups()
        parts = {"host": host}
        if user:
            parts["user"] = user
        if password:
            parts["password"] = password
        if port:
            parts["port"] = port
        return parts
    # key=value pairs, quoting a value with spaces in single quotes (same shape as a libpq DSN).
    parts = {}
    for key, quoted, bare in re.findall(r"(\w+)\s*=\s*(?:'((?:[^'\\]|\\.)*)'|(\S+))", dsn_or_url):
        parts[key] = quoted.replace("\\'", "'") if quoted or bare == "" else bare
    if not parts.get("host"):
        raise ValueError(f"Not a valid MySQL connection string: {dsn_or_url!r}. Expected host=... user=...")
    return parts


def _format(parts: dict[str, str]) -> str:
    """The reverse of _parse: a dict back into one key=value string, quoting values with spaces."""
    def one(k, v):
        return f"{k}='{v}'" if re.search(r"\s", v) else f"{k}={v}"
    return " ".join(one(k, v) for k, v in parts.items() if v)


def build_dsn(url: str, password: str | None = None) -> str:
    """A mysql:// URL or key=value string as one normalised key=value DSN, port defaulted."""
    parts = _parse(url)
    parts.setdefault("port", str(DEFAULT_PORT))
    if password:
        parts["password"] = password
    return _format(parts)


def identity(dsn: str, schema: str) -> tuple[str, str, str]:
    """(host, port, database): the DSN never carries a database, so `schema` fills that slot."""
    parts = _parse(dsn)
    host = parts.get("host", "localhost")
    host = "localhost" if host in ("127.0.0.1", "::1") else host
    return host, str(parts.get("port", DEFAULT_PORT)), schema or ""


def describe(dsn: str, schema: str) -> str:
    """The connection for display: user@host:port/database, never the password."""
    parts = _parse(dsn)
    host, port, db = identity(dsn, schema)
    user = parts.get("user")
    return f"{f'{user}@' if user else ''}{host}:{port}/{db}"


def without_password(dsn: str) -> str:
    """The DSN with the password left out, so it can be saved."""
    return _format({k: v for k, v in _parse(dsn).items() if k not in ("password", "passwd")})


def redact(text: str, dsn: str) -> str:
    """Remove the DSN's password from a message, the same way sources.postgres does."""
    text = re.sub(r"password\s*=\s*('(?:[^'\\]|\\.)*'|\S+)", "password=•••", text)
    pw = _parse(dsn).get("password")
    return text.replace(pw, "•••") if pw and len(pw) >= 4 else text


def attach(con: duckdb.DuckDBPyConnection, settings, read_only: bool = True) -> None:
    """ATTACH the whole MySQL server onto `con` as `src` (DuckDB's mysql_scanner): every database
    becomes visible as a schema, so `src.<schema>.<table>` works just like Postgres."""
    load_extension(con, "mysql")
    mode = ", READ_ONLY" if read_only else ""
    try:
        con.execute("ATTACH '" + settings.dsn.replace("'", "''") + f"' AS src (TYPE mysql{mode})")
    except duckdb.Error as e:
        raise ConnectionError(redact(str(e), settings.dsn)) from None


@contextmanager
def connect(settings, read_only: bool = True):
    """An in-memory DuckDB connection with this MySQL server attached as `src`.

    Introspection runs through this (information_schema, via the attachment) rather than a
    native MySQL client: no extra pip dependency, and it's exactly the same connection export
    uses to read data, so "can I see the table" and "can I read the table" are one guarantee.
    """
    con = duckdb_connect()
    attach(con, settings, read_only=read_only)
    try:
        yield con
    finally:
        con.close()


def list_schemas(settings) -> list[str]:
    """Databases that hold at least one table this user can see (no system schemas), sorted."""
    placeholders = ", ".join("?" * len(_SYSTEM_SCHEMAS))
    with connect(settings) as con:
        rows = con.execute(
            "SELECT DISTINCT table_schema FROM src.information_schema.tables "
            f"WHERE table_type = 'BASE TABLE' AND table_schema NOT IN ({placeholders}) ORDER BY 1",
            list(_SYSTEM_SCHEMAS),
        ).fetchall()
        return [r[0] for r in rows]


def list_tables(settings) -> list[str]:
    """Names of the ordinary tables in the configured database (no views), sorted."""
    with connect(settings) as con:
        rows = con.execute(
            "SELECT table_name FROM src.information_schema.tables "
            "WHERE table_schema = ? AND table_type = 'BASE TABLE' ORDER BY 1",
            [settings.schema],
        ).fetchall()
        return [r[0] for r in rows]


def columns(settings, table: str) -> list[tuple[str, str]]:
    """[(column_name, data_type), ...] in table order."""
    with connect(settings) as con:
        cols = con.execute(
            "SELECT column_name, data_type FROM src.information_schema.columns "
            "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
            [settings.schema, table],
        ).fetchall()
    if not cols:
        raise ValueError(f"Table {settings.schema}.{table} not found in MySQL")
    return cols


def table_stats(settings, table: str) -> dict:
    """Row estimate and on-disk size, from MySQL's own (approximate, InnoDB) table statistics."""
    with connect(settings) as con:
        row = con.execute(
            "SELECT table_rows, data_length, index_length FROM src.information_schema.tables "
            "WHERE table_schema = ? AND table_name = ?",
            [settings.schema, table],
        ).fetchone()
    if row is None:
        raise ValueError(f"Table {settings.schema}.{table} not found in MySQL")
    rows, data_len, index_len = (v or 0 for v in row)
    return {
        "rows_estimate": rows,
        "total_bytes": data_len + index_len,
        "table_bytes": data_len,
        "index_bytes": index_len,
    }


def distinct_hint(settings, table: str) -> dict[str, int]:
    """MySQL has no fast, portable approx-distinct read without ANALYZE TABLE and version-
    dependent histogram stats (information_schema.COLUMN_STATISTICS, 8.0+ only). Returning
    nothing just means auto-generated example queries skip that heuristic (presets.py)."""
    return {}
