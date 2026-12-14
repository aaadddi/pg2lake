"""Settings, read from environment variables with local-dev defaults."""

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    """Where pg2lake reads from and writes to. Built by get_settings(); frozen so it can be shared.

    pg_dsn      libpq connection string for the source Postgres
    pg_schema   Postgres schema whose tables are converted
    home        project folder; out/ and warehouse/ default to folders inside it
    out_dir     converted copies, one folder per format: out/<format>/<table>
    warehouse   the Iceberg SQLite catalog (catalog.db) and the pg2lake catalog (pg2lake.db)
    namespace   Iceberg namespace the tables are registered in (defaults to pg_schema)
    """
    pg_dsn: str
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


def get_settings() -> Settings:
    """Settings from PG2LAKE_* environment variables, with defaults for the local Docker setup.

    PG2LAKE_PG_DSN, PG2LAKE_PG_SCHEMA, PG2LAKE_HOME, PG2LAKE_OUT, PG2LAKE_WAREHOUSE, PG2LAKE_NAMESPACE.
    Paths are resolved to absolute paths, because Iceberg metadata and the Spark container need them.
    """
    home = Path(os.environ.get("PG2LAKE_HOME", _START_DIR)).resolve()
    schema = os.environ.get("PG2LAKE_PG_SCHEMA", "public")
    return Settings(
        pg_dsn=os.environ.get(
            "PG2LAKE_PG_DSN", "host=localhost port=5432 user=postgres password=pg dbname=postgres"
        ),
        pg_schema=schema,
        home=home,
        out_dir=Path(os.environ.get("PG2LAKE_OUT", home / "out")).resolve(),
        warehouse=Path(os.environ.get("PG2LAKE_WAREHOUSE", home / "warehouse")).resolve(),
        # The Iceberg namespace mirrors the Postgres schema name by default.
        namespace=os.environ.get("PG2LAKE_NAMESPACE", schema),
    )
