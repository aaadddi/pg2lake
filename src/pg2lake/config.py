"""Settings: which Postgres to read, and where the copies go.

make_settings() builds them from explicit values (the Python API, --url, the UI's connection
form); get_settings() fills whatever is missing from PG2LAKE_* environment variables.
"""

import hashlib
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

# The local Docker Postgres from the README, used when no connection is given.
DEFAULT_DSN = "host=localhost port=5432 user=postgres password=pg dbname=postgres"


@dataclass(frozen=True)
class Settings:
    """Where pg2lake reads from and writes to. Frozen so it can be shared.

    pg_dsn      libpq connection string for the source Postgres (left out of repr: it may hold a password)
    pg_schema   Postgres schema whose tables are converted
    home        project folder; out/ and warehouse/ default to folders inside it
    out_dir     converted copies, one folder per format: out/<format>/<table>
    warehouse   the Iceberg SQLite catalog (catalog.db) and the pg2lake catalog (pg2lake.db)
    namespace   Iceberg namespace the tables are registered in (defaults to pg_schema)
    """
    pg_dsn: str = field(repr=False)
    pg_schema: str
    home: Path
    out_dir: Path
    warehouse: Path
    namespace: str

    @property
    def catalog_uri(self) -> str:
        """SQLAlchemy URI of the Iceberg SQL catalog that PyIceberg uses."""
        return f"sqlite:///{self.warehouse / 'catalog.db'}"


# The directory pg2lake started in. Read once: the ClickHouse engine briefly changes the process's
# working directory while it queries (see engines._fs_root), and settings must not follow that.
_START_DIR = os.getcwd()


def build_dsn(url: str, password: str | None = None) -> str:
    """Any libpq connection (postgresql://user:pw@host/db?sslmode=require, or "host=... dbname=...")
    as one normalised key=value string. `password`, when given, replaces the one in the URL, so it
    can be passed separately and needs no percent-encoding."""
    import psycopg
    from psycopg.conninfo import conninfo_to_dict, make_conninfo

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


def _source(dsn: str) -> tuple[str, str, str]:
    """(host, port, dbname) a DSN points at, with libpq's defaults filled in."""
    from psycopg.conninfo import conninfo_to_dict

    d = conninfo_to_dict(dsn)
    host = d.get("host") or d.get("hostaddr") or os.environ.get("PGHOST", "localhost")
    host = "localhost" if host in ("127.0.0.1", "::1") else host
    user = d.get("user") or os.environ.get("PGUSER", "")
    return str(host), str(d.get("port") or os.environ.get("PGPORT", "5432")), \
        str(d.get("dbname") or os.environ.get("PGDATABASE") or user or "postgres")


def describe(settings: Settings) -> str:
    """The connection for display: user@host:port/dbname, never the password."""
    from psycopg.conninfo import conninfo_to_dict

    host, port, db = _source(settings.pg_dsn)
    user = conninfo_to_dict(settings.pg_dsn).get("user")
    return f"{f'{user}@' if user else ''}{host}:{port}/{db}"


def source_id(settings: Settings) -> str:
    """Which database and schema the copies come from, without user or password."""
    host, port, db = _source(settings.pg_dsn)
    return f"{host}:{port}/{db} schema {settings.pg_schema}"


def redact(text: str, dsn: str) -> str:
    """Remove the DSN's password from a message (DuckDB's connection errors quote the whole DSN)."""
    from psycopg.conninfo import conninfo_to_dict

    text = re.sub(r"password\s*=\s*('(?:[^'\\]|\\.)*'|\S+)", "password=•••", text)
    pw = conninfo_to_dict(dsn).get("password")
    return text.replace(str(pw), "•••") if pw and len(str(pw)) >= 4 else text


def default_home(dsn: str, schema: str) -> Path:
    """Where a source's copies go when no home is given.

    Each database + schema gets its own folder, pg2lake-data/<host>-<db>-<schema>-<hash>, because
    copies are named after tables: two databases that both have `orders` must not overwrite each
    other. The local default database keeps using the start folder itself (out/, warehouse/).
    """
    start = Path(_START_DIR)
    src = (*_source(dsn), schema)
    if src == (*_source(DEFAULT_DSN), "public"):
        return start
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", f"{src[0]}-{src[2]}-{schema}").strip("._")[:80]
    return start / "pg2lake-data" / f"{slug}-{hashlib.sha256(repr(src).encode()).hexdigest()[:6]}"


def make_settings(url: str | None = None, password: str | None = None, schema: str | None = None,
                  home: str | Path | None = None) -> Settings:
    """Settings from explicit values; anything left out comes from the environment, then defaults.

    PG2LAKE_PG_DSN (URL or key=value), PG2LAKE_PG_SCHEMA, PG2LAKE_HOME, PG2LAKE_OUT,
    PG2LAKE_WAREHOUSE, PG2LAKE_NAMESPACE. A password may also come from PGPASSWORD or ~/.pgpass,
    which libpq reads itself. Paths are made absolute: Iceberg metadata and Spark need them.
    An explicit `home` wins over PG2LAKE_OUT / PG2LAKE_WAREHOUSE.
    """
    env = os.environ
    dsn = build_dsn(url or env.get("PG2LAKE_PG_DSN") or DEFAULT_DSN, password)
    schema = schema or env.get("PG2LAKE_PG_SCHEMA") or "public"
    given = home or env.get("PG2LAKE_HOME")
    base = (Path(_START_DIR) / Path(given).expanduser() if given else default_home(dsn, schema)).resolve()
    out = None if home else env.get("PG2LAKE_OUT")
    warehouse = None if home else env.get("PG2LAKE_WAREHOUSE")
    return Settings(
        pg_dsn=dsn, pg_schema=schema, home=base,
        out_dir=Path(out or base / "out").resolve(),
        warehouse=Path(warehouse or base / "warehouse").resolve(),
        # The Iceberg namespace mirrors the Postgres schema name by default.
        namespace=env.get("PG2LAKE_NAMESPACE") or schema,
    )


def get_settings() -> Settings:
    """Settings from the environment only (see make_settings)."""
    return make_settings()
