"""The Iceberg side, and the DuckDB connection over every copy.

  get_catalog     PyIceberg SQL catalog (SQLite) in the warehouse folder
  register_table  Parquet files -> Iceberg table with add_files: metadata only, no data copied
  connect         DuckDB with one view per Iceberg table (the original two-target setup)
  connect_all     DuckDB with a schema per target (iceberg, delta, parquet, orc, ...), used by
                  the DuckDB engine
"""

import shutil
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.transforms import DayTransform, IdentityTransform, MonthTransform, YearTransform

from ..connection.config import Settings
from ..connection.duck import connect as connect_duckdb
from ..connection.duck import load_extension
from ..storage import iceberg_files
from . import formats
from .catalog import is_s3

# pg2lake's --transform names -> PyIceberg partition transforms (same meaning as export.TRANSFORMS).
ICEBERG_TRANSFORMS = {
    "year": YearTransform,
    "month": MonthTransform,
    "day": DayTransform,
    "identity": IdentityTransform,
}


# Iceberg table properties set by CDC (cdc/iceberg.py): where the table came from, and the log position
# its data holds. The position is there only while the table is being replicated.
CDC_SOURCE = "pg2lake.cdc.source"
CDC_POSITION = "pg2lake.cdc.lsn"


def get_catalog(settings: Settings) -> Catalog:
    """The PyIceberg SQL catalog (SQLite in the warehouse folder), with the namespace created."""
    settings.warehouse.mkdir(parents=True, exist_ok=True)
    catalog = SqlCatalog(
        "pg2lake",
        uri=settings.catalog_uri,
        warehouse=f"file://{settings.warehouse}",
        **{"py-io-impl": "pg2lake.storage.iceberg_files.TableIO"},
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


def drop_table(settings: Settings, table: str) -> None:
    """Remove an Iceberg table, its metadata and its own data/ folder, if it exists. The Parquet copy in
    out/ is not touched. Refuses a table CDC is keeping up to date."""
    from ..cdc import state

    catalog, ident = get_catalog(settings), (settings.namespace, table)
    pipeline = state.load(settings.warehouse)
    try:
        old = catalog.load_table(ident)
    except NoSuchTableError:
        return
    except FileNotFoundError:                 # its files are gone, so only the catalog entry is left
        old = None
    if pipeline and pipeline.state == "replicating" and table in pipeline.tables:
        raise ValueError(f"The Iceberg table {table} is kept up to date by CDC. Run `pg2lake cdc drop` first.")
    if old is None:
        catalog.drop_table(ident)
        return
    if is_s3(old.location()):                 # the entry goes last, so that a failure can be tried again
        iceberg_files.remove_table(old.location())
        catalog.drop_table(ident)
        return
    old_meta = Path(old.metadata_location.removeprefix("file://")).parent
    catalog.drop_table(ident)
    # `pg2lake doctor --apply` may have rewritten the table into its own data/ folder; those
    # files belong to the dropped table only. (The Parquet copy in out/ is never in there.)
    from ..doctor.maintenance import clear_table_data

    clear_table_data(old.location())
    # drop_table keeps the old metadata files. Left there, they sit next to the new table's
    # with the same version numbers (00001-<uuid>.metadata.json), and readers that pick the
    # "latest" file by number (ClickHouse) could read the dropped table. They're metadata
    # only: the data files live in out/ and are not touched.
    if old_meta.name == "metadata" and old_meta.is_dir():
        shutil.rmtree(old_meta)


def _local_files(settings: Settings, table: str, source_dir: Path | None) -> tuple:
    """(schema, addresses) of the Parquet files in a folder. An error if there are none, or if they differ in schema."""
    source_dir = (source_dir or formats.location(settings.out_dir, "parquet", table)).resolve()
    files = [Path(f) for f in formats.parquet_files(source_dir)]
    if not files:
        raise FileNotFoundError(f"No Parquet files under {source_dir}. Run `pg2lake export {table}` first.")

    # Basic schema-drift check: every file must have the same columns and types.
    first = pq.read_schema(files[0])
    for f in files[1:]:
        if _schema_key(pq.read_schema(f)) != _schema_key(first):
            raise ValueError(f"Schema of {f} differs from {files[0]}; refusing to mix them in one table.")
    return first, [f"file://{f}" for f in files]


def register_table(
    settings: Settings,
    table: str,
    source_dir: Path | None = None,
    partition_by: str | None = None,
    transform: str = "month",
    location: Path | str | None = None,
    in_s3: list[str] | None = None,
) -> RegisterResult:
    """Make an Iceberg table out of existing Parquet files, without rewriting them.

    Re-registering replaces the table definition (the Parquet files are untouched). `location` is the
    table's own folder, by default one in the warehouse folder. `in_s3` gives the addresses of files in S3 instead of a
    `source_dir`; they must all have the same schema.
    """
    if in_s3 is None:
        first, files = _local_files(settings, table, source_dir)
    else:
        from ..storage import s3

        files = in_s3
        first = pq.read_schema(files[0].removeprefix(s3.PREFIX), filesystem=s3.filesystem(files[0]))

    catalog = get_catalog(settings)
    ident = (settings.namespace, table)
    start = time.perf_counter()
    drop_table(settings, table)
    address = str(location) if location is None or is_s3(location) else f"file://{location}"
    tbl = catalog.create_table(ident, schema=first.remove_metadata(), location=address if location else None)

    try:
        if partition_by:
            if transform not in ICEBERG_TRANSFORMS:
                raise ValueError(f"transform must be one of {', '.join(ICEBERG_TRANSFORMS)}")
            with tbl.update_spec() as spec:
                spec.add_field(partition_by, ICEBERG_TRANSFORMS[transform](), f"{partition_by}_{transform}")

        # Metadata-only: Iceberg manifests now point at the existing files.
        with formats.storable(table, "Iceberg"):
            tbl.add_files(file_paths=files)
    except BaseException:
        # Without data, the new table would break every later query. Its files go too, for the reason in drop_table.
        catalog.drop_table(ident)
        folder = Path(iceberg_files.plain(tbl.metadata_location)).parent
        if not is_s3(tbl.metadata_location) and folder.name == "metadata":
            shutil.rmtree(folder, ignore_errors=True)
        raise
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


def versions(settings: Settings) -> tuple[tuple[str, str], ...]:
    """(table, current metadata file) of every Iceberg table: differs after any commit. Read straight from
    the catalog's SQLite file, so it is cheap enough to ask on every click."""
    db = settings.warehouse / "catalog.db"
    if not db.exists():
        return ()
    con = sqlite3.connect(db)
    try:
        return tuple(con.execute("SELECT table_name, metadata_location FROM iceberg_tables "
                                 "WHERE table_namespace = ? ORDER BY 1", (settings.namespace,)).fetchall())
    except sqlite3.OperationalError:       # not created yet
        return ()
    finally:
        con.close()


def missing_tables(settings: Settings) -> dict[str, str]:
    """Iceberg tables on this computer whose metadata file can't be found -> the table's folder."""
    paths = {table: Path(iceberg_files.plain(location)) for table, location in versions(settings) if not is_s3(location)}
    return {table: str(path.parent.parent) for table, path in paths.items() if not path.exists()}


def unreadable_in_s3(settings: Settings) -> dict[str, str]:
    """Iceberg tables in S3 that can't be opened now -> why. One small request per table."""
    from ..storage import s3

    found = {}
    for table, location in versions(settings):
        if is_s3(location):
            try:
                if not s3.exists(location):
                    found[table] = f"{location} is gone"
            except s3.S3Error as e:
                found[table] = str(e)
    return found


def open_table(settings: Settings, table: str):
    """The Iceberg table called `table`, or an error that says how to make one."""
    from pyiceberg.exceptions import NoSuchTableError

    try:
        return get_catalog(settings).load_table((settings.namespace, table))
    except NoSuchTableError:
        have = ", ".join(list_tables(settings))
        raise ValueError(f"There is no Iceberg table called {table}. " + (f"Iceberg tables: {have}. " if have else "")
                         + f"To make one from the source table, run `pg2lake sync {table}`.") from None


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


def iceberg_view(con: duckdb.DuckDBPyConnection, table: str, metadata_location: str) -> None:
    """Point the view iceberg.<table> at one version of the table."""
    metadata = iceberg_files.let_read(con, metadata_location)
    con.execute("CREATE SCHEMA IF NOT EXISTS iceberg")
    con.execute(f"""CREATE OR REPLACE VIEW iceberg."{table}" AS SELECT * FROM iceberg_scan('{metadata}')""")


def connect_all(settings: Settings, problems: dict | None = None,
                only: str | None = None, pinned: str | None = None) -> tuple[duckdb.DuckDBPyConnection, dict[str, list[str]]]:
    """One DuckDB connection that can read every converted dataset.

    Each target gets a schema with views named like the Postgres tables:
      iceberg.<table>            Iceberg tables in the catalog
      delta.<table>              Delta tables (the Parquet copy with a _delta_log)
      <format>.<table>           latest conversion of <table> to <format> (parquet, orc, avro, ...)
    Iceberg and Delta tables whose data files are gone are left out; pass `problems` (a dict)
    to get {"iceberg.<table>": reason} for them. `only` limits it to one table, and `pinned`
    is then the metadata file of the Iceberg version to open instead of the current one.
    Run the same unqualified SQL against a target with `SET search_path = '<target>'`.
    Never put a table's views in `main`: DuckDB always looks there too, so a query on a target without the
    table would read that copy instead of failing.
    Query this connection directly, not through cursors: ORC and Arrow IPC are pyarrow
    datasets registered on this connection only.
    Returns (connection, {target: [tables]}).
    """
    from . import catalog, tableformats
    from .export import PART_COL

    problems = {} if problems is None else problems
    con = connect_duckdb()
    targets: dict[str, list[str]] = {}
    for name in list_tables(settings):
        if only not in (None, name):
            continue
        st = tableformats.status(settings, name, "iceberg")
        if not st.ok:
            problems[f"iceberg.{name}"] = st.detail
            continue
        try:
            load_extension(con, "iceberg")
        except Exception as e:
            problems[f"iceberg.{name}"] = f"DuckDB's iceberg extension can't be loaded: {str(e).splitlines()[0]}"
            continue
        iceberg_view(con, name, pinned or get_catalog(settings).load_table((settings.namespace, name)).metadata_location)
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
            alias = f"__{c.format}_{c.source_table}"
            if catalog.is_s3(c.location):
                from ..storage import s3_copies

                src = s3_copies.duckdb_source(con, c, alias)
            else:
                src = formats.duckdb_source(con, c.format, Path(c.location), alias)
            con.execute(f'CREATE OR REPLACE VIEW "{c.format}"."{c.source_table}" AS SELECT * FROM {src}')
        except Exception as e:   # one unreadable copy must not hide the others
            problems[f"{c.format}.{c.source_table}"] = f"{type(e).__name__}: {str(e).splitlines()[0]}"
            continue
        targets.setdefault(c.format, []).append(c.source_table)
    return con, targets
