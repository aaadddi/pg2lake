"""Postgres -> Parquet, using DuckDB's Postgres extension.

The interesting decisions are about layout, not about moving bytes:
  * target file size   -> avoid thousands of tiny files
  * partitioning       -> each file holds one month/day/year of a date column
  * sorting            -> tighter min/max stats, so engines skip more data
"""

import shutil
import time
from dataclasses import dataclass, field
from pathlib import Path

from . import pg
from .config import Settings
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
    table: str
    dest: Path
    rows: int
    files: int
    bytes: int
    seconds: float
    pg_total_bytes: int
    pg_table_bytes: int
    file_sizes: list[int] = field(default_factory=list)


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def export_table(
    settings: Settings,
    table: str,
    target_file_size: str = "256MB",
    partition_by: str | None = None,
    transform: str = "month",
    sort_by: list[str] | None = None,
) -> ExportResult:
    cols = [c for c, _ in pg.columns(settings, table)]
    for c in [partition_by, *(sort_by or [])]:
        if c and c not in cols:
            raise ValueError(f"Column {c!r} not in {table}. Columns: {', '.join(cols)}")
    if transform not in TRANSFORMS:
        raise ValueError(f"transform must be one of {', '.join(TRANSFORMS)}")

    dest = settings.out_dir / table
    if dest.exists():
        shutil.rmtree(dest)  # a re-export replaces the previous one
    dest.parent.mkdir(parents=True, exist_ok=True)

    src = f"pg.{_quote(settings.pg_schema)}.{_quote(table)}"
    select = "SELECT *"
    options = ["FORMAT parquet", "COMPRESSION zstd", f"FILE_SIZE_BYTES '{target_file_size}'"]
    if partition_by:
        expr = TRANSFORMS[transform].format(col=_quote(partition_by))
        select += f", {expr} AS {PART_COL}"
        # The helper column decides the folder; it is not written into the files.
        options.append(f"PARTITION_BY ({PART_COL})")
    query = f"{select} FROM {src}"
    if sort_by:
        query += " ORDER BY " + ", ".join(_quote(c) for c in sort_by)

    con = connect_with_postgres(settings.pg_dsn)
    start = time.perf_counter()
    con.execute(f"COPY ({query}) TO '{dest}' ({', '.join(options)})")
    seconds = time.perf_counter() - start

    files = sorted(dest.rglob("*.parquet"))
    rows = con.execute(
        "SELECT COALESCE(SUM(num_rows), 0) FROM parquet_file_metadata(?)",
        [[str(f) for f in files]],
    ).fetchone()[0]
    con.close()

    stats = pg.table_stats(settings, table)
    sizes = [f.stat().st_size for f in files]
    return ExportResult(
        table=table,
        dest=dest,
        rows=int(rows),
        files=len(files),
        bytes=sum(sizes),
        seconds=seconds,
        pg_total_bytes=stats["total_bytes"],
        pg_table_bytes=stats["table_bytes"],
        file_sizes=sizes,
    )
