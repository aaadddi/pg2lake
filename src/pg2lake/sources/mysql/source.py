"""MySQL (and MariaDB) as a pg2lake source: connection, introspection and data reading, all
through DuckDB's `mysql_scanner` extension, attached as `src`.

Unlike Postgres (sources/postgres/), this needs no separate native client library: once
attached, DuckDB exposes the server's own `information_schema` as `src.information_schema.*`,
with each MySQL database showing up as a schema (`src.<database>.<table>`) - the same shape
as Postgres's `src.<schema>.<table>`, so copies/export.py doesn't need to special-case either kind.

A normalised DSN never names a database (one in the URL becomes `Settings.schema`): attaching the whole server (not one database) is what
makes every database visible as a schema. `Settings.schema` is the chosen database name, used
to filter introspection queries and to qualify table references, exactly like a Postgres schema.
"""

import re
from contextlib import contextmanager
from urllib.parse import quote, unquote, urlsplit

import duckdb

from ...connection.duck import connect as duckdb_connect
from ...connection.duck import load_extension
from ..column import Column

LABEL = "MySQL"
DEFAULT_PORT = 3306
# Databases MySQL creates for itself: never real user tables.
SYSTEM_SCHEMAS = ("information_schema", "performance_schema", "mysql", "sys")


# Options DuckDB's MySQL reader understands, besides the address and login. Anything else is refused: an option
# that is silently ignored, such as a misspelled TLS one, is worse than an error.
_OPTIONS = ("socket", "connect_timeout", "compression", "ssl_mode", "ssl_ca", "ssl_capath", "ssl_cert", "ssl_key",
            "ssl_cipher", "ssl_crl", "ssl_crlpath")
_KEYS = ("host", "port", "user", "password", "database", *_OPTIONS)
_ALIASES = {"passwd": "password", "db": "database", "dbname": "database", "sslmode": "ssl_mode"}
# How other tools (and Postgres) spell the TLS modes.
_SSL_MODES = {"disable": "disabled", "prefer": "preferred", "require": "required", "verify-ca": "verify_ca",
              "verify-full": "verify_identity"}
_SECRET = "__pg2lake_mysql"
# DuckDB's defaults for MySQL change values, and `verify` couldn't tell: it reads the source the same way.
_READER_SETTINGS = {
    "mysql_tinyint1_as_boolean": "false",       # a TINYINT(1) can hold 5, which would become true
    "mysql_session_time_zone": "'+00:00'",      # TIMESTAMPs in UTC, not in the server's time zone
    "mysql_enable_remote_pushdown": "false",    # MySQL's MIN and COUNT include 0000-00-00, which is read as NULL
}
EXAMPLE = "mysql://user@host:3306/database"

_PAIR = re.compile(r"""(\w[\w-]*)\s*=\s*(?:'((?:[^'\\]|\\.)*)'|"((?:[^"\\]|\\.)*)"|([^\s'"]\S*)|(?=\s|$))(?=\s|$)""")


def _parse(dsn_or_url: str) -> dict[str, str]:
    """A MySQL URL or "host=... user=..." string as a dict with the names in _KEYS.

    Errors never repeat the text, because it may hold a password.
    """
    text = dsn_or_url.strip()
    if not text:
        raise ValueError(f"Empty MySQL URL. Expected e.g. {EXAMPLE}")
    is_url = bool(re.match(r"[\w+.-]+://", text))
    found = _parse_url(text) if is_url else _parse_pairs(text)
    parts = {}
    for key, value in found:
        key = key.lower().replace("-", "_")
        key = _ALIASES.get(key, key)
        if key not in _KEYS:
            # In a key=value string, the "name" can be the end of a password that wasn't quoted: don't show it.
            raise ValueError(f"Unknown MySQL option{f' {key!r}' if is_url else ''}. "
                             f"Supported: {', '.join(_OPTIONS)}")
        if value:
            parts[key] = value
    if not parts.get("host"):
        raise ValueError(f"The MySQL connection has no host. Expected {EXAMPLE} or host=... user=...")
    if not parts.get("port", "0").isdigit():
        raise ValueError("The MySQL port must be a number")
    _check_tls(parts)
    return parts


def _parse_url(url: str) -> list[tuple[str, str]]:
    """The (name, value) pairs in a mysql:// URL, percent-decoded."""
    scheme, _, rest = url.partition("://")
    if scheme.lower().split("+")[0] not in ("mysql", "mariadb"):
        raise ValueError(f"Not a MySQL URL. Expected {EXAMPLE}")
    address = re.split(r"[/?#]", rest, maxsplit=1)[0]
    if "@" not in address and "@" in rest:
        raise ValueError("The user name or password in the MySQL URL has a character that ends the address. Write / as "
                         "%2F, ? as %3F and # as %23, or leave the password out of the URL and give it separately")
    try:
        parts = urlsplit(url)
        host, port = parts.hostname, parts.port
    except ValueError:          # its message can quote part of the password
        raise ValueError(f"Not a valid MySQL URL. Expected {EXAMPLE}") from None
    pairs = [("host", host or ""), ("port", str(port or "")), ("user", unquote(parts.username or "")),
             ("password", unquote(parts.password or "")), ("database", unquote(parts.path.strip("/")))]
    for option in filter(None, parts.query.split("&")):
        name, _, value = option.partition("=")
        pairs.append((unquote(name), unquote(value)))
    return pairs


def _parse_pairs(text: str) -> list[tuple[str, str]]:
    """The (name, value) pairs in a key=value string. A value with spaces needs single or double quotes, and a
    backslash before a quote or backslash inside them."""
    if _PAIR.sub("", text).strip():
        raise ValueError("Not a valid MySQL connection string. Expected host=... user=..., with quotes around a value "
                         "that has spaces")
    return [(m[1], m[4] or re.sub(r"\\(.)", r"\1", m[2] or m[3] or "")) for m in _PAIR.finditer(text)]


def _check_tls(parts: dict[str, str]) -> None:
    """Normalise ssl_mode, and refuse settings that look safer than they are.

    Tested against a server with an untrusted certificate: DuckDB's reader only checks it when both ssl_ca and
    ssl_mode are given, and never checks that the host name matches.
    """
    if "ssl_mode" in parts:
        mode = parts["ssl_mode"].lower()
        parts["ssl_mode"] = mode = _SSL_MODES.get(mode, mode)
        if mode not in ("disabled", "preferred", "required", "verify_ca", "verify_identity"):
            raise ValueError("ssl_mode must be disabled, preferred, required or verify_ca")
        if mode == "verify_identity":
            raise ValueError("ssl_mode=verify_identity isn't available: DuckDB's MySQL reader doesn't check the host "
                             "name. Use ssl_mode=verify_ca with ssl_ca=/path/to/ca.pem")
        if mode == "verify_ca" and "ssl_ca" not in parts:
            raise ValueError("ssl_mode=verify_ca needs ssl_ca=/path/to/ca.pem; without it nothing is verified")
    elif "ssl_ca" in parts:
        parts["ssl_mode"] = "verify_ca"


def _escape(value: str) -> str:
    """A value as it is written inside double quotes, the only quotes DuckDB's reader understands."""
    return value.replace("\\", "\\\\").replace('"', '\\"')


def _format(parts: dict[str, str]) -> str:
    """The reverse of _parse: a dict as one key=value string for DuckDB."""
    def one(k, v):
        return f"{k}={v}" if re.fullmatch(r"[\w.:/-]+", v, re.ASCII) else f'{k}="{_escape(v)}"'
    return " ".join(one(k, v) for k, v in parts.items() if v)


def build_dsn(url: str, password: str | None = None) -> str:
    """A mysql:// URL or key=value string as one normalised key=value DSN, port defaulted. The database is left
    out (see the module docstring); schema_in() returns it."""
    parts = _parse(url)
    parts.pop("database", None)
    parts.setdefault("port", str(DEFAULT_PORT))
    if password:
        parts["password"] = password
    return _format(parts)


def schema_in(url: str) -> str:
    """The database a URL or key=value string names, or ""."""
    return _parse(url).get("database", "") if url.strip() else ""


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
    return _format({k: v for k, v in _parse(dsn).items() if k != "password"})


def public_url(dsn: str) -> tuple[str, bool]:
    """The DSN as a URL that can be shown, and whether a password was left out."""
    parts = _parse(dsn)
    has_password, host = bool(parts.pop("password", "")), parts.pop("host")
    user = f"{quote(parts.pop('user'), safe='')}@" if parts.get("user") else ""
    port = parts.pop("port", DEFAULT_PORT)
    options = "&".join(f"{name}={quote(value, safe='')}" for name, value in parts.items() if name != "database")
    return f"mysql://{user}{f'[{host}]' if ':' in host else host}:{port}/{'?' + options if options else ''}", has_password


def redact(text: str, dsn: str) -> str:
    """Remove the DSN's password from a message, the same way sources/postgres/source.py does."""
    text = re.sub(r"""passw(?:or)?d\s*=\s*('(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*"|\S+)""", "password=•••", text)
    pw = _parse(dsn).get("password", "")
    for form in (_escape(pw), pw):
        text = text.replace(form, "•••") if len(pw) >= 4 else text
    return text


def _literal(value: str) -> str:
    """A value as an SQL string."""
    return "'" + value.replace("'", "''") + "'"


def attach(con: duckdb.DuckDBPyConnection, settings, read_only: bool = True, database: str | None = None) -> None:
    """ATTACH the whole MySQL server onto `con` as `src` (DuckDB's mysql_scanner): every database
    becomes visible as a schema, so `src.<schema>.<table>` works just like Postgres. With `database`, only that one is
    attached, and it is what table names mean in queries sent to the server.

    The login goes in a DuckDB secret, held in memory and only while attaching: in the connection string, a "?"
    would be read as the start of URL options, and DuckDB would repeat the password in its errors."""
    load_extension(con, "mysql")
    parts = _parse(settings.dsn)
    if database:
        parts["database"] = database
    login = {k: parts.pop(k) for k in ("user", "password") if k in parts}
    mode = ", READ_ONLY" if read_only else ""
    try:
        for name, value in _READER_SETTINGS.items():
            con.execute(f"SET GLOBAL {name} = {value}")       # GLOBAL: con.cursor() doesn't inherit SET
        con.execute(f"CREATE OR REPLACE TEMPORARY SECRET {_SECRET} (TYPE mysql"
                    + "".join(f", {k.upper()} {_literal(v)}" for k, v in login.items()) + ")")
        con.execute(f"ATTACH {_literal(_format(parts))} AS src (TYPE mysql{mode}, SECRET {_SECRET})")
    except duckdb.Error as e:
        raise ConnectionError(redact(str(e), settings.dsn)) from None
    finally:
        con.execute(f"DROP SECRET IF EXISTS {_SECRET}")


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


def impatient(settings, seconds: int):
    """The same settings: replication.connect already gives up after 10 seconds."""
    return settings


def list_schemas(settings) -> list[str]:
    """Databases that hold at least one table this user can see (no system schemas), sorted."""
    placeholders = ", ".join("?" * len(SYSTEM_SCHEMAS))
    with connect(settings) as con:
        rows = con.execute(
            "SELECT DISTINCT table_schema FROM src.information_schema.tables "
            f"WHERE table_type = 'BASE TABLE' AND table_schema NOT IN ({placeholders}) ORDER BY 1",
            list(SYSTEM_SCHEMAS),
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


def unreadable(settings, tables: list[str]) -> list[str]:
    """Those that this user may not read. MySQL also lists tables on which a user has another right, such as INSERT,
    or SELECT on only some columns: that is why all columns are asked for."""
    out, schema = [], settings.schema.replace("`", "``")
    with connect(settings) as con:
        for t in tables:
            query = f"SELECT * FROM `{schema}`.`{t.replace('`', '``')}` LIMIT 0"
            try:
                con.execute("SELECT * FROM mysql_query('src', ?)", [query]).fetchall()
            except duckdb.Error as error:
                if "denied" not in str(error):
                    raise
                out.append(t)
    return out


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


def table_schema(settings, table: str) -> list[Column]:
    """The columns in table order, with their full types, such as varchar(50)."""
    with connect(settings) as con:
        rows = con.execute(
            "SELECT column_name, column_type, is_nullable = 'YES', column_key = 'PRI' FROM src.information_schema.columns "
            "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position", [settings.schema, table]).fetchall()
        return [Column(*row) for row in rows]


def all_table_stats(settings) -> dict[str, tuple[int | None, int]]:
    """Every table's (row estimate, bytes without indexes), from MySQL's statistics, which can be a day old."""
    with connect(settings) as con:
        return {name: (rows, size or 0) for name, rows, size in con.execute(
            "SELECT table_name, table_rows, data_length FROM src.information_schema.tables "
            "WHERE table_schema = ? AND table_type = 'BASE TABLE'", [settings.schema]).fetchall()}


def distinct_hint(settings, table: str) -> dict[str, int]:
    """MySQL has no fast, portable approx-distinct read without ANALYZE TABLE and version-
    dependent histogram stats (information_schema.COLUMN_STATISTICS, 8.0+ only). Returning
    nothing just means auto-generated example queries skip that heuristic (query/presets.py)."""
    return {}
