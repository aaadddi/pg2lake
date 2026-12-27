"""Settings: which source database to read, and where the copies go.

make_settings() builds them from explicit values (the Python API, --url, the UI's connection
form), PG2LAKE_* environment variables and the settings file (config_file.py), in that order.

The source-specific work (parsing a URL, describing a connection, redacting a password) is
dispatched to `sources.get(kind)`: this module only holds the parts that are the same for every
kind - the Settings shape itself, and where a source's copies live on disk.
"""

import hashlib
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

from .. import sources
from . import config_file

DEFAULT_KIND = "postgres"
LOCAL_SPARK = "sc://localhost:15002"                    # docker-compose.yml
_LOCAL_POSTGRES = ("localhost", "5432", "postgres")     # the README's Docker example: host, port, database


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
    other. The README's local Postgres uses the start folder itself (out/, warehouse/).
    """
    start = Path(_START_DIR)
    ident = (*sources.get(kind).identity(dsn, schema), schema)
    if kind == DEFAULT_KIND and ident == (*_LOCAL_POSTGRES, "public"):
        return start
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", f"{ident[0]}-{ident[2]}-{schema}").strip("._")[:80]
    return start / "pg2lake-data" / f"{slug}-{hashlib.sha256(repr((kind, *ident)).encode()).hexdigest()[:6]}"


def default_schema(kind: str) -> str:
    """"public" for Postgres. MySQL has no usual database name, so one must be given."""
    if kind == DEFAULT_KIND:
        return "public"
    raise ValueError(f"Which {sources.LABELS[kind]} database? Add it to the URL (mysql://user@host:3306/database) "
                     "or pass --schema (schema= in Python)")


class NoDatabase(ValueError):
    """No source database was given anywhere."""

    def __init__(self):
        super().__init__("No database given. Pass --url (url= in Python), or run `pg2lake config --init` and fill in "
                         f"{config_file.NAME}")


def make_settings(url: str | None = None, password: str | None = None, schema: str | None = None,
                  home: str | Path | None = None, kind: str | None = None) -> Settings:
    """Settings from explicit values; what is left out comes from the environment, then pg2lake.toml, then defaults.

    PG2LAKE_KIND (postgres or mysql), PG2LAKE_PG_DSN (URL or key=value), PG2LAKE_PASSWORD, PG2LAKE_PG_SCHEMA,
    PG2LAKE_HOME, PG2LAKE_OUT, PG2LAKE_WAREHOUSE, PG2LAKE_NAMESPACE. A Postgres password may also
    come from PGPASSWORD or ~/.pgpass, which libpq reads itself. Paths are made absolute: Iceberg
    metadata and Spark need them. An explicit `home` wins over the other folders.

    A password only goes with the URL it was given for: PG2LAKE_PASSWORD is not used with an explicit `url`, and
    when the file has a URL but another one is used, the file's password, schema and folders are left out.
    """
    env = os.environ
    file = config_file.load(_START_DIR)
    source, folders = file["source"], file["folders"]
    if source.get("url") and (url or env.get("PG2LAKE_PG_DSN")):
        source = folders = {}
    kind = kind or env.get("PG2LAKE_KIND") or source.get("kind") or DEFAULT_KIND
    chosen = url or env.get("PG2LAKE_PG_DSN") or source.get("url")
    if not chosen:
        raise NoDatabase
    if not password and not url:
        password = env.get("PG2LAKE_PASSWORD") or source.get("password")
    dsn = build_dsn(chosen, password, kind)
    # A MySQL URL can name the database. One in an explicit url wins over the environment's schema.
    schema = (schema or (url and sources.get(kind).schema_in(url)) or env.get("PG2LAKE_PG_SCHEMA")
              or source.get("schema") or sources.get(kind).schema_in(chosen) or default_schema(kind))
    if home:
        folders = {"home": home}
    else:
        if env.get("PG2LAKE_HOME"):
            folders = {"home": env["PG2LAKE_HOME"]}
        folders = folders | {k: env[v] for k, v in (("out", "PG2LAKE_OUT"), ("warehouse", "PG2LAKE_WAREHOUSE")) if env.get(v)}
    given = folders.get("home")
    base = (Path(_START_DIR) / Path(given).expanduser() if given else default_home(dsn, schema, kind)).resolve()
    return Settings(
        dsn=dsn, schema=schema, home=base,
        out_dir=Path(folders.get("out") or base / "out").resolve(),
        warehouse=Path(folders.get("warehouse") or base / "warehouse").resolve(),
        # The Iceberg namespace mirrors the source schema/database name by default.
        namespace=env.get("PG2LAKE_NAMESPACE") or schema,
        kind=kind,
    )


def s3_login() -> dict[str, str]:
    """The S3 login and address: access_key_id, secret_access_key, session_token, region, endpoint, those that are set.
    Or, instead of keys, profile: the name of an AWS login in ~/.aws, chosen in pg2lake.toml.

    AWS's own variables win over pg2lake.toml. The keys are taken from one place only, never mixed. Without any,
    storage/s3.py asks AWS's command line tool, and then AWS's usual places: ~/.aws, or the role of the machine.
    """
    env, file = os.environ, config_file.load(_START_DIR)["s3"]
    keys = {k: env.get(f"AWS_{k.upper()}", "") for k in ("access_key_id", "secret_access_key", "session_token")}
    if not keys["access_key_id"]:
        keys = {"profile": file["profile"]} if file.get("profile") else {k: file.get(k, "") for k in keys}
    found = keys | {"region": env.get("AWS_REGION") or env.get("AWS_DEFAULT_REGION") or file.get("region", ""),
                    "endpoint": env.get("AWS_ENDPOINT_URL_S3") or env.get("AWS_ENDPOINT_URL") or file.get("endpoint", "")}
    if bool(found.get("access_key_id")) != bool(found.get("secret_access_key")):
        raise ValueError("S3 needs both access_key_id and secret_access_key, or neither")
    return {k: v for k, v in found.items() if v}


def spark_url() -> str:
    """The Spark Connect server: PG2LAKE_SPARK_URL, else pg2lake.toml, else the one in docker-compose.yml."""
    return os.environ.get("PG2LAKE_SPARK_URL") or config_file.load(_START_DIR)["engines"].get("spark_url") or LOCAL_SPARK


def to_environment(settings: Settings) -> dict[str, str]:
    """The variables that make get_settings() return these settings in another pg2lake process."""
    # The DSN has its password already; an empty PG2LAKE_PASSWORD stops one meant for another database replacing it.
    return {"PG2LAKE_PASSWORD": "", "PG2LAKE_KIND": settings.kind, "PG2LAKE_PG_DSN": settings.dsn, "PG2LAKE_PG_SCHEMA": settings.schema,
            "PG2LAKE_HOME": str(settings.home), "PG2LAKE_OUT": str(settings.out_dir),
            "PG2LAKE_WAREHOUSE": str(settings.warehouse), "PG2LAKE_NAMESPACE": settings.namespace}


def get_settings() -> Settings:
    """Settings with nothing given explicitly: from the environment and pg2lake.toml (see make_settings)."""
    return make_settings()
