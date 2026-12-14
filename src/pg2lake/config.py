"""Settings, read from environment variables with local-dev defaults."""

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    pg_dsn: str
    pg_schema: str
    home: Path
    out_dir: Path
    warehouse: Path
    namespace: str

    @property
    def catalog_uri(self) -> str:
        return f"sqlite:///{self.warehouse / 'catalog.db'}"


# The directory pg2lake started in. Read once: the ClickHouse engine briefly changes the process's
# working directory while it queries (see engines._fs_root), and settings must not follow that.
_START_DIR = os.getcwd()


def get_settings() -> Settings:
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
