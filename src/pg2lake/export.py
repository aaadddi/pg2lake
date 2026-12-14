"""Postgres -> any supported file format, using DuckDB's Postgres extension as the reader.

The interesting decisions are about layout, not about moving bytes:
  * target file size   -> avoid thousands of tiny files
  * partitioning       -> each file holds one month/day/year of a date column (Parquet)
  * sorting            -> tighter min/max stats, so engines skip more data

Each conversion is recorded in the pg2lake catalog with what it cost (files, bytes,
metadata, seconds).
"""

import time
from dataclasses import dataclass, field
from pathlib import Path

from . import catalog, formats, pg
from .config import Settings
from .doctor import parse_size
from .duck import connect_with_postgres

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
    dest: Path
    rows: int
    files: int
    bytes: int
    seconds: float
    pg_total_bytes: int
    pg_table_bytes: int
    metadata_files: int = 0
    metadata_bytes: int = 0
    file_sizes: list[int] = field(default_factory=list)


def _quote(name: str) -> str:
    """Quote an identifier for SQL (double quotes, embedded quotes doubled)."""
    return '"' + name.replace('"', '""') + '"'


def source_query(src: str, partition_by: str | None, transform: str, sort_by: list[str] | None) -> str:
    """The SELECT that feeds a writer: the table, plus the partition helper column and ORDER BY.

    `src` is an already-quoted table reference (pg."schema"."table" for Postgres). With
    partition_by, an extra __pg2lake_part column holds the folder value (e.g. the year); the
    Parquet writer turns it into hive folders (__pg2lake_part=1995/) instead of a stored column.
    """
    select = "SELECT *"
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
    target_file_size: str = "256MB",
    partition_by: str | None = None,
    transform: str = "month",
    sort_by: list[str] | None = None,
) -> ExportResult:
    """Convert one Postgres table to `fmt` and record it in the catalog.

    Checks the column names first, so a typo fails before any data is read. The write is
    atomic (formats.write): if it fails, the previous copy stays in place. Returns what was
    written; the same numbers go into the pg2lake catalog.
    """
    formats.get_format(fmt)
    cols = [c for c, _ in pg.columns(settings, table)]
    for c in [partition_by, *(sort_by or [])]:
        if c and c not in cols:
            raise ValueError(f"Column {c!r} not in {table}. Columns: {', '.join(cols)}")
    if transform not in TRANSFORMS:
        raise ValueError(f"transform must be one of {', '.join(TRANSFORMS)}")

    dest = formats.location(settings.out_dir, fmt, table)
    query = source_query(f"pg.{_quote(settings.pg_schema)}.{_quote(table)}", partition_by, transform, sort_by)

    con = connect_with_postgres(settings.pg_dsn)
    start = time.perf_counter()
    rows = formats.write(con, query, fmt, dest, parse_size(target_file_size),
                         partition_col=PART_COL if partition_by else None)
    seconds = time.perf_counter() - start
    con.close()

    m = formats.measure(fmt, dest)
    stats = pg.table_stats(settings, table)
    catalog.record(settings.warehouse, catalog.Conversion(
        source_table=table, format=fmt, location=str(dest),
        options={"target_file_size": target_file_size, "sort_by": sort_by,
                 "partition_by": partition_by, "transform": transform if partition_by else None},
        rows=rows, data_files=m["data_files"], data_bytes=m["data_bytes"], file_sizes=m["file_sizes"],
        metadata_files=m["metadata_files"], metadata_bytes=m["metadata_bytes"],
        write_seconds=seconds, pg_total_bytes=stats["total_bytes"],
    ))
    return ExportResult(
        table=table, format=fmt, dest=dest, rows=rows,
        files=m["data_files"], bytes=m["data_bytes"], seconds=seconds,
        pg_total_bytes=stats["total_bytes"], pg_table_bytes=stats["table_bytes"],
        metadata_files=m["metadata_files"], metadata_bytes=m["metadata_bytes"],
        file_sizes=m["file_sizes"],
    )
