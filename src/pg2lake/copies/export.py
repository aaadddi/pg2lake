"""Source database -> any supported file format, using DuckDB's attach as the reader
(sources.attach: postgres_scanner or mysql_scanner, depending on Settings.kind).

The interesting decisions are about layout, not about moving bytes:
  * target file size   -> avoid thousands of tiny files
  * partitioning       -> each file holds one month/day/year of a date column (Parquet)
  * sorting            -> tighter min/max stats, so engines skip more data

Each conversion is recorded in the pg2lake catalog with what it cost (files, bytes,
metadata, seconds).
"""

import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path

from .. import sources
from ..connection.config import Settings, redact, source_id
from ..connection.connections import connection_id
from ..connection.duck import connect_with_source
from ..doctor.health import parse_size
from ..storage import s3, s3_copies
from ..storage.folders import create_folder
from ..verify.fingerprint import Tap
from . import catalog, destination, formats, layout
from .destination import check_unused, choose_folder

TRANSFORMS = {
    "year": "strftime({col}, '%Y')",
    "month": "strftime({col}, '%Y-%m')",
    "day": "strftime({col}, '%Y-%m-%d')",
    "identity": "{col}",
}

PART_COL = "__pg2lake_part"


@dataclass
class ExportResult:
    """What export_table wrote: rows, data files and bytes, metadata, seconds, and the Postgres
    sizes to compare against. The same numbers are recorded in the catalog.
    """
    table: str
    format: str
    dest: Path | str                # a folder on this computer, or s3://...
    rows: int
    files: int
    bytes: int
    seconds: float
    pg_total_bytes: int
    pg_table_bytes: int
    metadata_files: int = 0
    metadata_bytes: int = 0
    file_sizes: list[int] = field(default_factory=list)
    conversions: dict[str, str] = field(default_factory=dict)   # column -> how its type was changed
    layout_note: str = ""                                       # what happened to a layout the doctor had repaired
    registered: list[str] = field(default_factory=list)         # table formats registered again over the new files
    not_registered: dict[str, str] = field(default_factory=dict)   # those where that failed -> why
    left_as_is: list[str] = field(default_factory=list)         # those that can't be made from a copy in S3


def _quote(name: str) -> str:
    """Quote an identifier for SQL (double quotes, embedded quotes doubled)."""
    return '"' + name.replace('"', '""') + '"'


# DuckDB types that at least one file or table format can't store. They are written as text in
# every format, so all copies of a table have the same columns and answer the same SQL.
_AS_TEXT = ("UUID", "ENUM", "INTERVAL", "TIME", "BIT", "HUGEINT", "UHUGEINT", "BIGNUM")
_AS_JSON = ("STRUCT", "MAP", "UNION")
# Unsigned integers (MySQL) -> the smallest signed type that holds every value: ORC, Avro and Iceberg have no
# unsigned ones.
_SIGNED = {"UTINYINT": "SMALLINT", "USMALLINT": "INTEGER", "UINTEGER": "BIGINT", "UBIGINT": "DECIMAL(20,0)"}


def portable_columns(con, src: str, src_types: dict[str, str]) -> tuple[dict[str, str], dict[str, str]]:
    """Which columns of `src` need converting, as ({column: SQL expression}, {column: note}).

    uuid, enum, time and interval become text; arrays and composite types become JSON text.
    A column that DuckDB itself types as JSON becomes text too, unchanged: Iceberg has no such type, and ClickHouse would
    rewrite the values. Postgres's and MySQL's json columns arrive as text already; Amazon Redshift's SUPER doesn't.
    Unsigned integers become the next larger signed type.
    A Postgres `numeric` without precision, or a MySQL `decimal` of more than 38 digits, is read by
    DuckDB as DOUBLE (about 15 significant digits): nothing to cast, but it is noted, because it is
    the one conversion that can lose digits.
    """
    exprs, notes = {}, {}
    for name, typ, *_ in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall():
        q, src_type = _quote(name), src_types.get(name, typ)
        if typ.endswith("]") or typ.startswith(_AS_JSON):
            exprs[name], notes[name] = f"CAST(to_json({q}) AS VARCHAR)", f"{src_type} → JSON text"
        elif typ == "JSON":
            exprs[name], notes[name] = f"CAST({q} AS VARCHAR)", f"{src_type} → JSON text"
        elif typ.split("(")[0].split(" ")[0] in _AS_TEXT:
            exprs[name], notes[name] = f"CAST({q} AS VARCHAR)", f"{src_type} → text"
        elif typ in _SIGNED:
            exprs[name], notes[name] = f"CAST({q} AS {_SIGNED[typ]})", f"unsigned {src_type} → {_SIGNED[typ].lower()}"
        elif typ == "DOUBLE" and src_type == "decimal":
            notes[name] = "decimal of more than 38 digits → double (about 15 digits)"
        elif typ == "DOUBLE" and src_type == "numeric":
            notes[name] = "numeric without precision → double (about 15 digits)"
    return exprs, notes


def source_query(src: str, partition_by: str | None, transform: str, sort_by: list[str] | None,
                 convert: dict[str, str] | None = None) -> str:
    """The SELECT that feeds a writer: the table, plus the partition helper column and ORDER BY.

    `src` is an already-quoted table reference (pg."schema"."table" for Postgres). With
    partition_by, an extra __pg2lake_part column holds the folder value (e.g. the year); the
    Parquet writer turns it into hive folders (__pg2lake_part=1995/) instead of a stored column.
    `convert` replaces columns by an expression (portable_columns).
    """
    select = "SELECT *"
    if convert:
        select += " REPLACE (" + ", ".join(f"{e} AS {_quote(c)}" for c, e in convert.items()) + ")"
    if partition_by:
        # The helper column decides the folder; it is not written into the files.
        select += f", {TRANSFORMS[transform].format(col=_quote(partition_by))} AS {PART_COL}"
    query = f"{select} FROM {src}"
    if sort_by:
        query += " ORDER BY " + ", ".join(_quote(c) for c in sort_by)
    return query


def export_table(
    settings: Settings,
    table: str,
    fmt: str = "parquet",
    target_file_size: str | None = None,
    partition_by: str | None = None,
    transform: str | None = None,
    sort_by: list[str] | None = None,
    folder: str = "",
) -> ExportResult:
    """Convert one source table to `fmt` and record it in the catalog.

    Checks the column names first, so a typo fails before any data is read. The write is
    atomic (formats.write): if it fails, the previous copy stays in place. Returns what was
    written; the same numbers go into the pg2lake catalog. `folder` is where to keep the copy
    (destination.py), on this computer or in S3; a copy already kept elsewhere is left there, but
    no longer used.

    Without a choice, the layout is the one the doctor gave the table, or the default (layout.py). Iceberg and Delta tables
    made from the previous Parquet copy are registered again. If that fails, the new copy stays and the result says why.
    """
    formats.get_format(fmt)
    if "/" in table or "\\" in table or '"' in table or table.startswith("."):
        raise ValueError(f"Can't convert {table!r}: the table name becomes a folder name")
    src_types = dict(sources.columns(settings, table))
    cols = list(src_types)
    chosen = layout.choose(settings, table, fmt, src_types, target_file_size, partition_by, transform, sort_by)
    for c in [chosen.partition_by, *(chosen.sort_by or [])]:
        if c and c not in cols:
            raise ValueError(f"Column {c!r} not in {table}. Columns: {', '.join(cols)}")
    if chosen.transform not in TRANSFORMS:
        raise ValueError(f"transform must be one of {', '.join(TRANSFORMS)}")

    from . import tableformats

    registered = tableformats.registered(settings, table) if fmt == "parquet" else []      # converting removes Delta's log
    claimed = catalog.claim(settings.warehouse, source_id(settings), connection_id(settings))
    try:
        result = _convert(settings, table, src_types, fmt, chosen, folder, registered)
    except BaseException:
        if claimed:
            catalog.release(settings.warehouse)
        raise
    if s3.is_s3(result.dest):
        result.left_as_is, registered = registered, []
    for table_format in registered:
        try:
            tableformats.register_again(settings, table, table_format)
            result.registered.append(table_format)
        except Exception as error:                 # the copy itself is fine
            result.not_registered[table_format] = redact(str(error), settings.dsn, settings.kind)
    return result


def _convert(settings: Settings, table: str, src_types: dict[str, str], fmt: str, chosen: layout.Layout,
             folder: str, registered: list[str]) -> ExportResult:
    """Do what export_table describes, for options that are known to be right. `registered` is only noted down."""
    from .tableformats import REGISTER_AS

    root = choose_folder(settings, table, fmt, folder)
    in_s3 = s3.is_s3(root)
    if in_s3:
        s3_copies.check(root, fmt, table)
    check_unused(settings, root, table, fmt)
    if not in_s3:
        create_folder(root)
    dest = destination.location(root, fmt, table)
    # Every source attaches as `src`, with its schema (Postgres) or database (MySQL) one level down.
    src = f"src.{_quote(settings.schema)}.{_quote(table)}"

    stats = sources.table_stats(settings, table)      # before writing: after it, nothing may fail until the copy is recorded

    # A copy for S3 is made on this computer first: it needs the disk space until it is uploaded.
    with tempfile.TemporaryDirectory(prefix=".s3-", dir=settings.warehouse) as tmp:
        written = formats.location(Path(tmp), fmt, table) if in_s3 else dest
        with formats.storable(table, formats.get_format(fmt).label):
            rows, notes, fingerprint, seconds = _write(settings, src, src_types, written, fmt, chosen)
        m = formats.measure(fmt, written)
        files, replaced = {}, []
        if in_s3:
            start = time.perf_counter()
            files, replaced = s3_copies.publish(written, root, fmt, table)
            seconds += time.perf_counter() - start

    catalog.record(settings.warehouse, catalog.Conversion(
        source_table=table, format=fmt, location=str(dest),
        options={"target_file_size": chosen.target_file_size, "sort_by": chosen.sort_by,
                 "partition_by": chosen.partition_by, "transform": chosen.transform if chosen.partition_by else None,
                 **({layout.REPAIRED: True} if chosen.repaired else {}),
                 **({"written": formats.written(dest)} if fmt == "parquet" and not in_s3 else {}),
                 **({REGISTER_AS: registered} if registered else {}),
                 "conversions": notes, "fingerprint": fingerprint,
                 **({"folder": str(root)} if root != settings.out_dir else {}),
                 **({"files": files} if in_s3 else {})},
        rows=rows, data_files=m["data_files"], data_bytes=m["data_bytes"], file_sizes=m["file_sizes"],
        metadata_files=m["metadata_files"], metadata_bytes=m["metadata_bytes"],
        write_seconds=seconds, pg_total_bytes=stats["total_bytes"],
    ))
    if replaced:
        s3.delete(dest, replaced)
    return ExportResult(
        table=table, format=fmt, dest=dest, rows=rows,
        files=m["data_files"], bytes=m["data_bytes"], seconds=seconds,
        pg_total_bytes=stats["total_bytes"], pg_table_bytes=stats["table_bytes"],
        metadata_files=m["metadata_files"], metadata_bytes=m["metadata_bytes"],
        file_sizes=m["file_sizes"], conversions=notes, layout_note=chosen.note,
    )


def _write(settings: Settings, src: str, src_types: dict[str, str], dest: Path, fmt: str,
           chosen: layout.Layout) -> tuple[int, dict[str, str], dict, float]:
    """Read the table and write it to a local folder. Returns (rows, how column types were changed, the fingerprint of
    what was written, seconds)."""
    con = connect_with_source(settings)
    try:
        convert, notes = portable_columns(con, src, src_types)
        tap = Tap(con, f"({source_query(src, None, "", None, convert)})")
        query = source_query(tap.relation, chosen.partition_by, chosen.transform, chosen.sort_by)
        start = time.perf_counter()
        rows = formats.write(con, query, fmt, dest, parse_size(chosen.target_file_size),
                             partition_col=PART_COL if chosen.partition_by else None)
        return rows, notes, tap.result(), time.perf_counter() - start
    finally:
        con.close()
