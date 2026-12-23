"""The Iceberg side, and the DuckDB connection over every copy.

  get_catalog     PyIceberg SQL catalog (SQLite) in the warehouse folder
  register_table  Parquet files -> Iceberg table with add_files: metadata only, no data copied
  connect         DuckDB with one view per Iceberg table (the original two-target setup)
  connect_all     DuckDB with a schema per target (iceberg, delta, parquet, orc, ...), used by
                  the DuckDB engine
"""

import shutil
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
from .duck import connect as connect_duckdb
from .duck import load_extension

# pg2lake's --transform names -> PyIceberg partition transforms (same meaning as export.TRANSFORMS).
ICEBERG_TRANSFORMS = {
    "year": YearTransform,
    "month": MonthTransform,
    "day": DayTransform,
    "identity": IdentityTransform,
}


def get_catalog(settings: Settings) -> Catalog:
    """The PyIceberg SQL catalog (SQLite in the warehouse folder), with the namespace created."""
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
    """What register_table did: files and rows registered, bytes, seconds, where the metadata
    is, and the partition spec (e.g. "year(l_shipdate)").
    """
    table: str
    files: int
    rows: int
    bytes: int
    seconds: float
    metadata_location: str
    partitioned_by: str | None


def _schema_key(schema) -> list[tuple[str, str]]:
    """A schema as [(name, type)], to check that every Parquet file has the same schema."""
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
    files = [Path(f) for f in formats.parquet_files(source_dir)]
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
        old = catalog.load_table(ident)
        old_meta = Path(old.metadata_location.removeprefix("file://")).parent
        catalog.drop_table(ident)
        # `pg2lake doctor --apply` may have rewritten the table into its own data/ folder; those
        # files belong to the dropped table only. (The Parquet copy in out/ is never in there.)
        from .maintenance import clear_table_data

        clear_table_data(old.location())
        # drop_table keeps the old metadata files. Left there, they sit next to the new table's
        # with the same version numbers (00001-<uuid>.metadata.json), and readers that pick the
        # "latest" file by number (ClickHouse) could read the dropped table. They're metadata
        # only: the data files live in out/ and are not touched.
        if old_meta.name == "metadata" and old_meta.is_dir():
            shutil.rmtree(old_meta)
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
    """Names of the Iceberg tables in the namespace, sorted."""
    catalog = get_catalog(settings)
    return sorted(name for _, name in catalog.list_tables(settings.namespace))


def table_stats(settings: Settings, table: str) -> dict:
    """Rows, data files and sizes, snapshots and partitioning of an Iceberg table, from its metadata."""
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
    """file:///a/b -> /a/b (DuckDB's readers take plain paths)."""
    return uri.removeprefix("file://")


def connect(settings: Settings, only: str | None = None) -> tuple[duckdb.DuckDBPyConnection, str]:
    """DuckDB connection where each lakehouse table is a view with its Postgres name.

    That lets the exact same SQL run against Postgres and against the lakehouse.
    Returns (connection, how) where `how` says which reader is in use. `only` limits it to one table.
    """
    con = connect_duckdb()
    catalog = get_catalog(settings)
    names = [name for _, name in catalog.list_tables(settings.namespace) if only in (None, name)]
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


def connect_all(settings: Settings, problems: dict | None = None,
                only: str | None = None) -> tuple[duckdb.DuckDBPyConnection, dict[str, list[str]]]:
    """One DuckDB connection that can read every converted dataset.

    Each target gets a schema with views named like the Postgres tables:
      iceberg.<table>            Iceberg tables in the catalog
      delta.<table>              Delta tables (the Parquet copy with a _delta_log)
      <format>.<table>           latest conversion of <table> to <format> (parquet, orc, avro, ...)
    Iceberg and Delta tables whose data files are gone are left out; pass `problems` (a dict)
    to get {"iceberg.<table>": reason} for them. `only` limits it to one table.
    Run the same unqualified SQL against a target with `SET search_path = '<target>'`.
    Query this connection directly, not through cursors: ORC and Arrow IPC are pyarrow
    datasets registered on this connection only.
    Returns (connection, {target: [tables]}).
    """
    from . import catalog, tableformats
    from .export import PART_COL

    problems = {} if problems is None else problems
    con, how = connect(settings, only)
    targets: dict[str, list[str]] = {}
    for name in list_tables(settings):
        if only not in (None, name):
            continue
        st = tableformats.status(settings, name, "iceberg")
        if not st.ok or how != "iceberg_scan":
            problems[f"iceberg.{name}"] = st.detail or how
            continue
        con.execute("CREATE SCHEMA IF NOT EXISTS iceberg")
        con.execute(f'CREATE OR REPLACE VIEW iceberg."{name}" AS SELECT * FROM main."{name}"')
        targets.setdefault("iceberg", []).append(name)
    for c in catalog.current(settings.warehouse, only, "parquet"):
        if not (Path(c.location) / "_delta_log").exists():
            continue
        st = tableformats.status(settings, c.source_table, "delta")
        if not st.ok:
            problems[f"delta.{c.source_table}"] = st.detail
            continue
        load_extension(con, "delta")
        con.execute("CREATE SCHEMA IF NOT EXISTS delta")
        # Hive partition folders become a Delta partition column; hide it so SELECT * matches Postgres.
        exclude = f" EXCLUDE ({PART_COL})" if c.options.get("partition_by") else ""
        con.execute(f'CREATE OR REPLACE VIEW delta."{c.source_table}" AS '
                    f"SELECT *{exclude} FROM delta_scan('{c.location}')")
        targets.setdefault("delta", []).append(c.source_table)
    for c in catalog.current(settings.warehouse, only):
        con.execute(f'CREATE SCHEMA IF NOT EXISTS "{c.format}"')
        try:
            src = formats.duckdb_source(con, c.format, Path(c.location), alias=f"__{c.format}_{c.source_table}")
            con.execute(f'CREATE OR REPLACE VIEW "{c.format}"."{c.source_table}" AS SELECT * FROM {src}')
        except Exception as e:   # one unreadable copy must not hide the others
            problems[f"{c.format}.{c.source_table}"] = f"{type(e).__name__}: {str(e).splitlines()[0]}"
            continue
        targets.setdefault(c.format, []).append(c.source_table)
    return con, targets
