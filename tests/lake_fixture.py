"""A small table written to every format and registered as Iceberg and Delta, with a known answer.

No Postgres needed: the copies are written from a DuckDB table, and DuckDB's answer on the
source table is the reference.
"""

from pathlib import Path

import duckdb

from pg2lake.connection.config import Settings
from pg2lake.copies import catalog, formats, tableformats
from pg2lake.copies.export import PART_COL, source_query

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


# Valid in Postgres and MySQL. "a_b" and "A_b_" are taken, so "a b" and "a-b" need other names in an Avro file.
ODD_NAMES = ["id", "a b", "a_b", "a-b", "A_b_", "2024", "é", "q\"x'`y", "naïve.col", "select", "\\n"]


def write_odd_names(con, folder, fmt, names=ODD_NAMES):
    """A table "odd" with one row, 0, 1, 2, ..., under these names."""
    columns = ", ".join(f"{i}::INTEGER AS {formats.quote(n)}" for i, n in enumerate(names))
    dest = formats.location(folder, fmt, "odd")
    formats.write(con, f"SELECT {columns}", fmt, dest, 1024**2)
    return dest


def build_lake(out_dir: Path, warehouse: Path, odd_names: bool = False) -> tuple[Settings, tuple]:
    """The table `t` in every format, and with `odd_names` the table `odd` in Avro."""
    s = Settings(dsn="", schema="public", home=out_dir.parent, out_dir=out_dir,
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
    if odd_names:
        catalog.record(s.warehouse, catalog.Conversion(
            source_table="odd", format="avro", location=str(write_odd_names(con, s.out_dir, "avro")), options={}, rows=1,
            data_files=1, data_bytes=0, file_sizes=[], metadata_files=0, metadata_bytes=0, write_seconds=0.0))
    tableformats.register(s, "t", "iceberg")
    tableformats.register(s, "t", "delta")
    return s, con.execute(CHECK).fetchall()[0]
