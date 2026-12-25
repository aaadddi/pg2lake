"""Settings: which source database to read, and where the copies go.

make_settings() builds them from explicit values (the Python API, --url, the UI's connection
form); get_settings() fills whatever is missing from PG2LAKE_* environment variables.

The source-specific work (parsing a URL, describing a connection, redacting a password) is
dispatched to `sources.get(kind)`: this module only holds the parts that are the same for every
kind - the Settings shape itself, and where a source's copies live on disk.
"""

import hashlib
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

from . import sources
from .sources.postgres import DEFAULT_DSN  # the local Docker Postgres from the README

DEFAULT_KIND = "postgres"


@dataclass(frozen=True)
class Settings:
    """Where pg2lake reads from and writes to. Frozen so it can be shared.

    kind        which source database this is ("postgres", "mysql"); picks the sources.* module
    dsn         connection string for the source database (left out of repr: it may hold a password)
    schema      the schema (Postgres) or database (MySQL) whose tables are converted
    home        project folder; out/ and warehouse/ default to folders inside it
    out_dir     converted copies, one folder per format: out/<format>/<table>
    warehouse   the Iceberg SQLite catalog (catalog.db) and the pg2lake catalog (pg2lake.db)
    namespace   Iceberg namespace the tables are registered in (defaults to schema)
    """
    dsn: str = field(repr=False)
    schema: str
    home: Path
    out_dir: Path
    warehouse: Path
    namespace: str
    kind: str = DEFAULT_KIND

    @property
    def catalog_uri(self) -> str:
        """SQLAlchemy URI of the Iceberg SQL catalog that PyIceberg uses."""
        return f"sqlite:///{self.warehouse / 'catalog.db'}"


# The directory pg2lake started in. Read once: the ClickHouse engine briefly changes the process's
# working directory while it queries (see engines._fs_root), and settings must not follow that.
_START_DIR = os.getcwd()


def build_dsn(url: str, password: str | None = None, kind: str = DEFAULT_KIND) -> str:
    """Any URL or key=value connection string for `kind`, as one normalised DSN. `password`, when
    given, replaces the one in the URL, so it can be passed separately with no percent-encoding."""
    return sources.get(kind).build_dsn(url, password)


def describe(settings: Settings) -> str:
    """The connection for display: user@host:port/database, never the password."""
    return sources.get(settings.kind).describe(settings.dsn, settings.schema)


def source_id(settings: Settings) -> str:
    """Which database and schema the copies come from, without user or password."""
    host, port, db = sources.get(settings.kind).identity(settings.dsn, settings.schema)
    return f"{host}:{port}/{db} schema {settings.schema}"


def redact(text: str, dsn: str, kind: str = DEFAULT_KIND) -> str:
    """Remove the DSN's password from a message (DuckDB's connection errors quote the whole DSN)."""
    return sources.get(kind).redact(text, dsn)


def default_home(dsn: str, schema: str, kind: str = DEFAULT_KIND) -> Path:
    """Where a source's copies go when no home is given.

    Each database + schema gets its own folder, pg2lake-data/<host>-<db>-<schema>-<hash>, because
    copies are named after tables: two databases that both have `orders` must not overwrite each
    other. The local default (Postgres, the Docker default DSN) keeps using the start folder
    itself (out/, warehouse/).
    """
    start = Path(_START_DIR)
    ident = (*sources.get(kind).identity(dsn, schema), schema)
    if kind == DEFAULT_KIND and ident == (*sources.get(kind).identity(DEFAULT_DSN, "public"), "public"):
        return start
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", f"{ident[0]}-{ident[2]}-{schema}").strip("._")[:80]
    return start / "pg2lake-data" / f"{slug}-{hashlib.sha256(repr((kind, *ident)).encode()).hexdigest()[:6]}"


def default_schema(kind: str) -> str:
    """"public" for Postgres. MySQL has no usual database name, so one must be given."""
    if kind == DEFAULT_KIND:
        return "public"
    raise ValueError(f"Which {sources.LABELS[kind]} database? Add it to the URL (mysql://user@host:3306/database) "
                     "or pass --schema (schema= in Python)")


def make_settings(url: str | None = None, password: str | None = None, schema: str | None = None,
                  home: str | Path | None = None, kind: str | None = None) -> Settings:
    """Settings from explicit values; anything left out comes from the environment, then defaults.

    PG2LAKE_KIND (postgres or mysql), PG2LAKE_PG_DSN (URL or key=value), PG2LAKE_PG_SCHEMA,
    PG2LAKE_HOME, PG2LAKE_OUT, PG2LAKE_WAREHOUSE, PG2LAKE_NAMESPACE. A Postgres password may also
    come from PGPASSWORD or ~/.pgpass, which libpq reads itself. Paths are made absolute: Iceberg
    metadata and Spark need them. An explicit `home` wins over PG2LAKE_OUT / PG2LAKE_WAREHOUSE.
    """
    env = os.environ
    kind = kind or env.get("PG2LAKE_KIND") or DEFAULT_KIND
    dsn = build_dsn(url or env.get("PG2LAKE_PG_DSN") or (DEFAULT_DSN if kind == DEFAULT_KIND else ""), password, kind)
    # A MySQL URL can name the database. One in an explicit url wins over the environment's schema.
    schema = (schema or (url and sources.get(kind).schema_in(url)) or env.get("PG2LAKE_PG_SCHEMA")
              or sources.get(kind).schema_in(env.get("PG2LAKE_PG_DSN", ""))
              or default_schema(kind))
    given = home or env.get("PG2LAKE_HOME")
    base = (Path(_START_DIR) / Path(given).expanduser() if given else default_home(dsn, schema, kind)).resolve()
    out = None if home else env.get("PG2LAKE_OUT")
    warehouse = None if home else env.get("PG2LAKE_WAREHOUSE")
    return Settings(
        dsn=dsn, schema=schema, home=base,
        out_dir=Path(out or base / "out").resolve(),
        warehouse=Path(warehouse or base / "warehouse").resolve(),
        # The Iceberg namespace mirrors the source schema/database name by default.
        namespace=env.get("PG2LAKE_NAMESPACE") or schema,
        kind=kind,
    )


def to_environment(settings: Settings) -> dict[str, str]:
    """The variables that make get_settings() return these settings in another pg2lake process."""
    return {"PG2LAKE_KIND": settings.kind, "PG2LAKE_PG_DSN": settings.dsn, "PG2LAKE_PG_SCHEMA": settings.schema,
            "PG2LAKE_HOME": str(settings.home), "PG2LAKE_OUT": str(settings.out_dir),
            "PG2LAKE_WAREHOUSE": str(settings.warehouse), "PG2LAKE_NAMESPACE": settings.namespace}


def get_settings() -> Settings:
    """Settings from the environment only (see make_settings)."""
    return make_settings()
