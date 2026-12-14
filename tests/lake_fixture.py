"""A small table written to every format and registered as Iceberg and Delta, with a known answer.

No Postgres needed: the copies are written from a DuckDB table, and DuckDB's answer on the
source table is the reference.
"""

from pathlib import Path

import duckdb

from pg2lake import catalog, formats, tableformats
from pg2lake.config import Settings
from pg2lake.export import PART_COL, source_query

ROWS = 30_000
SOURCE = f"""
CREATE TABLE t AS
SELECT range::BIGINT AS id,
       (range * 1.25)::DECIMAL(15, 2) AS price,
       DATE '1992-01-01' + (range % 2500)::INTEGER AS day,
       CASE WHEN range % 11 = 0 THEN NULL ELSE 'name ' || (range % 97) END AS name
FROM range({ROWS})
"""
CHECK = ("SELECT count(*) AS n, sum(id) AS ids, sum(price) AS prices, min(day) AS d0, max(day) AS d1, "
         "count(name) AS names FROM t")


def build_lake(out_dir: Path, warehouse: Path) -> tuple[Settings, tuple]:
    s = Settings(pg_dsn="", pg_schema="public", home=out_dir.parent, out_dir=out_dir,
                 warehouse=warehouse, namespace="public")
    con = duckdb.connect()
    con.execute(SOURCE)
    for fmt in formats.FORMATS:
        part = "day" if fmt == "parquet" else None   # partitioned Parquet: the trickiest layout
        dest = formats.location(s.out_dir, fmt, "t")
        q = source_query("t", part, "year", ["id"])
        rows = formats.write(con, q, fmt, dest, 1024**3, partition_col=PART_COL if part else None)
        m = formats.measure(fmt, dest)
        catalog.record(s.warehouse, catalog.Conversion(
            source_table="t", format=fmt, location=str(dest),
            options={"partition_by": part, "transform": "year" if part else None},
            rows=rows, data_files=m["data_files"], data_bytes=m["data_bytes"], file_sizes=m["file_sizes"],
            metadata_files=m["metadata_files"], metadata_bytes=m["metadata_bytes"], write_seconds=0.0))
    tableformats.register(s, "t", "iceberg")
    tableformats.register(s, "t", "delta")
    return s, con.execute(CHECK).fetchall()[0]
