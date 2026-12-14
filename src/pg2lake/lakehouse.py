"""The Iceberg side: catalog, registering Parquet files, and querying with DuckDB."""

import time
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.transforms import DayTransform, IdentityTransform, MonthTransform, YearTransform

from . import formats
from .config import Settings
from .duck import load_extension

ICEBERG_TRANSFORMS = {
    "year": YearTransform,
    "month": MonthTransform,
    "day": DayTransform,
    "identity": IdentityTransform,
}


def get_catalog(settings: Settings) -> Catalog:
    settings.warehouse.mkdir(parents=True, exist_ok=True)
    catalog = SqlCatalog(
        "pg2lake",
        uri=settings.catalog_uri,
        warehouse=f"file://{settings.warehouse}",
    )
    catalog.create_namespace_if_not_exists(settings.namespace)
    return catalog


@dataclass
class RegisterResult:
    table: str
    files: int
    rows: int
    bytes: int
    seconds: float
    metadata_location: str
    partitioned_by: str | None


def _schema_key(schema) -> list[tuple[str, str]]:
    return [(f.name, str(f.type)) for f in schema]


def register_table(
    settings: Settings,
    table: str,
    source_dir: Path | None = None,
    partition_by: str | None = None,
    transform: str = "month",
) -> RegisterResult:
    """Make an Iceberg table out of existing Parquet files, without rewriting them.

    Re-registering replaces the table definition (the Parquet files are untouched).
    """
    source_dir = (source_dir or formats.location(settings.out_dir, "parquet", table)).resolve()
    files = sorted(source_dir.rglob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"No Parquet files under {source_dir}. Run `pg2lake export {table}` first.")

    # Basic schema-drift check: every file must have the same columns and types.
    first = pq.read_schema(files[0])
    for f in files[1:]:
        if _schema_key(pq.read_schema(f)) != _schema_key(first):
            raise ValueError(f"Schema of {f} differs from {files[0]}; refusing to mix them in one table.")

    catalog = get_catalog(settings)
    ident = (settings.namespace, table)
    start = time.perf_counter()
    try:
        catalog.drop_table(ident)
    except NoSuchTableError:
        pass
    tbl = catalog.create_table(ident, schema=first.remove_metadata())

    if partition_by:
        if transform not in ICEBERG_TRANSFORMS:
            raise ValueError(f"transform must be one of {', '.join(ICEBERG_TRANSFORMS)}")
        with tbl.update_spec() as spec:
            spec.add_field(partition_by, ICEBERG_TRANSFORMS[transform](), f"{partition_by}_{transform}")

    # Metadata-only: Iceberg manifests now point at the existing files.
    tbl.add_files(file_paths=[f"file://{f}" for f in files])
    seconds = time.perf_counter() - start

    tbl = catalog.load_table(ident)
    stats = tbl.inspect.files().select(["record_count", "file_size_in_bytes"]).to_pydict()
    return RegisterResult(
        table=table,
        files=len(stats["record_count"]),
        rows=sum(stats["record_count"]),
        bytes=sum(stats["file_size_in_bytes"]),
        seconds=seconds,
        metadata_location=tbl.metadata_location,
        partitioned_by=f"{transform}({partition_by})" if partition_by else None,
    )


def list_tables(settings: Settings) -> list[str]:
    catalog = get_catalog(settings)
    return sorted(name for _, name in catalog.list_tables(settings.namespace))


def table_stats(settings: Settings, table: str) -> dict:
    tbl = get_catalog(settings).load_table((settings.namespace, table))
    files = tbl.inspect.files().select(["file_path", "record_count", "file_size_in_bytes"]).to_pydict()
    sizes = files["file_size_in_bytes"]
    return {
        "rows": sum(files["record_count"]),
        "files": len(sizes),
        "bytes": sum(sizes),
        "file_sizes": sizes,
        "snapshots": len(tbl.metadata.snapshots),
        "partitioning": ", ".join(
            f"{f.transform}({tbl.schema().find_column_name(f.source_id)})" for f in tbl.spec().fields
        ) or "unpartitioned",
        "metadata_location": tbl.metadata_location,
    }


def _local_path(uri: str) -> str:
    return uri.removeprefix("file://")


def connect(settings: Settings) -> tuple[duckdb.DuckDBPyConnection, str]:
    """DuckDB connection where each lakehouse table is a view with its Postgres name.

    That lets the exact same SQL run against Postgres and against the lakehouse.
    Returns (connection, how) where `how` says which reader is in use.
    """
    con = duckdb.connect()
    catalog = get_catalog(settings)
    names = [name for _, name in catalog.list_tables(settings.namespace)]
    try:
        load_extension(con, "iceberg")
        how = "iceberg_scan"
    except Exception:
        how = "read_parquet (iceberg extension unavailable)"

    for name in names:
        tbl = catalog.load_table((settings.namespace, name))
        if how == "iceberg_scan":
            src = f"iceberg_scan('{_local_path(tbl.metadata_location)}')"
        else:
            # Fallback: read the current snapshot's data files directly.
            # Correct only while the table has no delete files.
            paths = [_local_path(t.file.file_path) for t in tbl.scan().plan_files()]
            src = f"read_parquet({paths!r}, hive_partitioning = false)"
        con.execute(f'CREATE OR REPLACE VIEW "{name}" AS SELECT * FROM {src}')
    return con, how


def connect_all(settings: Settings) -> tuple[duckdb.DuckDBPyConnection, dict[str, list[str]]]:
    """One DuckDB connection that can read every converted dataset.

    Each target gets a schema with views named like the Postgres tables:
      iceberg.<table>            Iceberg tables in the catalog
      <format>.<table>           latest conversion of <table> to <format> (parquet, orc, avro, ...)
    Run the same unqualified SQL against a target with `SET search_path = '<target>'`.
    Query this connection directly, not through cursors: ORC and Arrow IPC are pyarrow
    datasets registered on this connection only.
    Returns (connection, {target: [tables]}).
    """
    from . import catalog

    con, how = connect(settings)
    targets: dict[str, list[str]] = {}
    iceberg_tables = list_tables(settings)
    if iceberg_tables and how == "iceberg_scan":
        con.execute("CREATE SCHEMA IF NOT EXISTS iceberg")
        for name in iceberg_tables:
            con.execute(f'CREATE OR REPLACE VIEW iceberg."{name}" AS SELECT * FROM main."{name}"')
        targets["iceberg"] = iceberg_tables
    for c in catalog.current(settings.warehouse):
        con.execute(f'CREATE SCHEMA IF NOT EXISTS "{c.format}"')
        src = formats.duckdb_source(con, c.format, Path(c.location), alias=f"__{c.format}_{c.source_table}")
        con.execute(f'CREATE OR REPLACE VIEW "{c.format}"."{c.source_table}" AS SELECT * FROM {src}')
        targets.setdefault(c.format, []).append(c.source_table)
    return con, targets
