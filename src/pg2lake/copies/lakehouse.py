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

from ..connection import workspaces
from ..connection.config import Settings
from ..connection.duck import connect as connect_duckdb
from ..connection.duck import load_extension
from ..doctor.health import parse_size
from ..storage import iceberg_files
from . import date_limits, formats
from .catalog import is_s3
from .layout import Layout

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
    layout: Layout | None = None,
) -> RegisterResult:
    """Make an Iceberg table out of existing Parquet files, without rewriting them.

    Re-registering replaces the table definition (the Parquet files are untouched). `location` is the
    table's own folder, by default one in the warehouse folder. `in_s3` gives the addresses of files in S3 instead of a
    `source_dir`; they must all have the same schema. `layout` is given if the files were written in the layout of the
    doctor's repair: the table then says so too, as the repaired one did.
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

        if layout:
            with tbl.transaction() as tx:
                tx.set_properties({"write.target-file-size-bytes": str(parse_size(layout.target_file_size))})
                if layout.sort_by:
                    with tx.update_sort_order() as order:
                        for column in layout.sort_by:
                            order.asc(column, IdentityTransform())

        # Metadata-only: Iceberg manifests now point at the existing files.
        with formats.storable(table, "Iceberg"):
            date_limits.add_files(tbl, files)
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


def every_version(settings: Settings) -> tuple[tuple[str, str, str], ...]:
    """(target, table, current metadata file) of the Iceberg tables of every replication of this project. The target is
    "iceberg", or "iceberg@<name>" (connection/workspaces.py). As cheap as versions()."""
    return tuple((workspaces.target_of(s), table, place) for s in workspaces.every(settings).values() for table, place in versions(s))


def missing_tables(settings: Settings) -> dict[str, str]:
    """Iceberg tables on this computer whose metadata file can't be found -> the table's folder."""
    paths = {table: Path(iceberg_files.plain(location)) for table, location in versions(settings) if not is_s3(location)}
    return {table: str(path.parent.parent) for table, path in paths.items() if not path.exists()}


def in_s3(settings: Settings) -> dict[str, str]:
    """{Iceberg table: its folder} of those kept in S3. From the catalog on this computer: S3 isn't asked."""
    return {table: location.rpartition("/metadata/")[0] for table, location in versions(settings) if is_s3(location)}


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


def iceberg_view(con: duckdb.DuckDBPyConnection, target: str, table: str, metadata_location: str) -> None:
    """Point the view <target>.<table> at one version of an Iceberg table."""
    metadata = iceberg_files.let_read(con, metadata_location)
    con.execute(f'CREATE SCHEMA IF NOT EXISTS "{target}"')
    con.execute(f"""CREATE OR REPLACE VIEW "{target}"."{table}" AS SELECT * FROM iceberg_scan('{metadata}')""")


def _every_copy(settings: Settings, only: str | None) -> list[tuple[str, str, str]]:
    """(target, table, where it is) of every copy, or only this table's: Iceberg, Delta, then the plain formats."""
    from . import catalog

    out = [(target, table, place) for target, table, place in every_version(settings) if only in (None, table)]
    out += [("delta", c.source_table, c.location) for c in catalog.current(settings.warehouse, only, "parquet")
            if not is_s3(c.location) and (Path(c.location) / "_delta_log").exists()]
    return out + [(c.format, c.source_table, c.location) for c in catalog.current(settings.warehouse, only)]


def open_copy(con: duckdb.DuckDBPyConnection, settings: Settings, target: str, table: str, problems: dict,
              pinned: str | None = None) -> bool:
    """Make the view <target>.<table> on a connection. If the copy can't be used, False, with the reason in
    problems["<target>.<table>"]. `pinned` is the metadata file of the Iceberg version to open instead of the current one."""
    from . import catalog, tableformats
    from .export import PART_COL

    name = f"{target}.{table}"
    in_iceberg = workspaces.is_iceberg(target)
    if in_iceberg:
        settings = workspaces.of_target(settings, target)
    if in_iceberg or target == "delta":
        st = tableformats.status(settings, table, "iceberg" if in_iceberg else target)
        if not st.ok:
            problems[name] = st.detail
            return False
    if in_iceberg:
        try:
            load_extension(con, "iceberg")
        except Exception as e:
            problems[name] = f"DuckDB's iceberg extension can't be loaded: {str(e).splitlines()[0]}"
            return False
        iceberg_view(con, target, table, pinned or get_catalog(settings).load_table((settings.namespace, table)).metadata_location)
        return True
    c = catalog.current(settings.warehouse, table, "parquet" if target == "delta" else target)[0]
    con.execute(f'CREATE SCHEMA IF NOT EXISTS "{target}"')
    if target == "delta":
        load_extension(con, "delta")
        # Hive partition folders become a Delta partition column; hide it so SELECT * matches Postgres.
        exclude = f" EXCLUDE ({PART_COL})" if c.options.get("partition_by") else ""
        con.execute(f'CREATE OR REPLACE VIEW delta."{table}" AS SELECT *{exclude} FROM delta_scan(\'{c.location}\')')
        return True
    try:
        alias = f"__{target}_{table}"
        if is_s3(c.location):
            from ..storage import s3_copies

            src = s3_copies.duckdb_source(con, c, alias)
        else:
            src = formats.duckdb_source(con, target, Path(c.location), alias)
        con.execute(f'CREATE OR REPLACE VIEW "{target}"."{table}" AS SELECT * FROM {src}')
    except Exception as e:   # one unreadable copy must not hide the others
        from ..storage import s3

        problems[name] = s3.explain(e) or f"{type(e).__name__}: {str(e).splitlines()[0]}"
        return False
    return True


def connect_all(settings: Settings, problems: dict | None = None, only: str | None = None,
                pinned: dict[str, str] | None = None, wanted: set[str] | None = None, waiting: set | None = None,
                con: duckdb.DuckDBPyConnection | None = None) -> tuple[duckdb.DuckDBPyConnection, dict[str, list[str]]]:
    """One DuckDB connection that can read every converted dataset.

    Each target gets a schema with views named like the Postgres tables:
      iceberg.<table>            Iceberg tables in the catalog
      "iceberg@<name>".<table>   those of the replication called <name>
      delta.<table>              Delta tables (the Parquet copy with a _delta_log)
      <format>.<table>           latest conversion of <table> to <format> (parquet, orc, avro, ...)
    Iceberg and Delta tables whose data files are gone are left out; pass `problems` (a dict)
    to get {"iceberg.<table>": reason} for them. `only` limits it to one table, and `pinned`
    then has the metadata file of the Iceberg version to open instead of the current one, by target. `wanted` limits it to these targets.
    With `waiting` (a set), copies in S3 are listed but not opened, and S3 isn't asked: they are added to the set as
    (target, table), and open_copy() makes their views when they are needed.
    Run the same unqualified SQL against a target with `SET search_path = '<target>'`.
    Never put a table's views in `main`: DuckDB always looks there too, so a query on a target without the
    table would read that copy instead of failing.
    `con` is a connection to use instead of a new one.
    Query this connection directly, not through cursors: ORC and Arrow IPC are pyarrow
    datasets registered on this connection only.
    Returns (connection, {target: [tables]}).
    """
    problems = {} if problems is None else problems
    con = con or connect_duckdb()
    targets: dict[str, list[str]] = {}
    for target, table, place in _every_copy(settings, only):
        if wanted is not None and target not in wanted:
            continue
        if waiting is not None and is_s3(place):
            waiting.add((target, table))
        elif not open_copy(con, settings, target, table, problems, (pinned or {}).get(target)):
            continue
        targets.setdefault(target, []).append(table)
    return con, targets
