"""Registering the Parquet copy as Iceberg and Delta, without Postgres.

Known answers: both table formats return exactly the source rows (partition helper column
hidden), both point at the very same Parquet files, and re-converting the Parquet copy
makes earlier registrations stale or broken until registered again.
"""

from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest

from pg2lake.connection.config import Settings
from pg2lake.copies import catalog, formats, lakehouse, tableformats
from pg2lake.copies.export import PART_COL, source_query

ROWS = 50_000
SOURCE = f"""
CREATE TABLE t AS
SELECT range::BIGINT AS id,
       (range * 1.25)::DECIMAL(15, 2) AS price,
       DATE '1992-01-01' + (range % 2500)::INTEGER AS day,
       'name ' || (range % 97) AS name
FROM range({ROWS})
"""


@pytest.fixture
def env(tmp_path):
    s = Settings(dsn="", schema="public", home=tmp_path, out_dir=tmp_path / "out",
                 warehouse=tmp_path / "warehouse", namespace="public")
    con = duckdb.connect()
    con.execute(SOURCE)
    return s, con


def convert_parquet(s, con, table="t", partition_by=None, sort_by=None):
    """What `pg2lake convert --formats parquet` does, with a DuckDB table as the source."""
    dest = formats.location(s.out_dir, "parquet", table)
    q = source_query("t", partition_by, "year", sort_by)
    rows = formats.write(con, q, "parquet", dest, 1024**3, partition_col=PART_COL if partition_by else None)
    m = formats.measure("parquet", dest)
    return catalog.record(s.warehouse, catalog.Conversion(
        source_table=table, format="parquet", location=str(dest),
        options={"partition_by": partition_by, "transform": "year" if partition_by else None, "sort_by": sort_by},
        rows=rows, data_files=m["data_files"], data_bytes=m["data_bytes"], file_sizes=m["file_sizes"],
        metadata_files=0, metadata_bytes=0, write_seconds=0.0))


def check_targets(s, expect):
    """Every expected target exposes exactly the source columns and rows."""
    problems = {}
    lake, targets = lakehouse.connect_all(s, problems)
    for tf in expect:
        assert "t" in targets.get(tf, []), (tf, problems)
        lake.execute(f"SET search_path = '{tf}'")
        cols = [r[0] for r in lake.execute("DESCRIBE SELECT * FROM t").fetchall()]
        assert cols == ["id", "price", "day", "name"]          # no __pg2lake_part
        n, ids, prices = lake.execute("SELECT count(*), sum(id), sum(price) FROM t").fetchall()[0]
        assert (n, ids) == (ROWS, ROWS * (ROWS - 1) // 2)
        assert prices == Decimal(ROWS * (ROWS - 1) // 2) * Decimal("1.25")   # exact decimal sum
    return problems


@pytest.mark.parametrize("partition_by", [None, "day"])
def test_register_iceberg_and_delta_share_files(env, partition_by):
    s, con = env
    convert_parquet(s, con, partition_by=partition_by, sort_by=["day"])
    ice = tableformats.register(s, "t", "iceberg")
    delta = tableformats.register(s, "t", "delta")
    assert ice.metadata_files > 0 and delta.metadata_files == 1   # one _delta_log commit

    for tf in ("iceberg", "delta"):
        st = tableformats.status(s, "t", tf)
        assert st.ok, st.detail

    # Same files, no copies.
    from deltalake import DeltaTable

    tbl = lakehouse.get_catalog(s).load_table(("public", "t"))
    ice_files = sorted(p.removeprefix("file://") for p in tbl.inspect.files().column("file_path").to_pylist())
    root = Path(formats.location(s.out_dir, "parquet", "t"))
    adds = pa.table(DeltaTable(str(root)).get_add_actions(flatten=True))
    delta_files = sorted(str(root / p) for p in adds.column("path").to_pylist())
    assert ice_files == delta_files == formats.parquet_files(root)
    if partition_by:
        assert len(ice_files) == 7   # 1992..1998

    check_targets(s, ["iceberg", "delta", "parquet"])


def test_parquet_reader_ignores_delta_log_checkpoints(env):
    s, con = env
    convert_parquet(s, con)
    tableformats.register(s, "t", "delta")
    root = formats.location(s.out_dir, "parquet", "t")
    fake_checkpoint = root / "_delta_log" / "00000000000000000010.checkpoint.parquet"
    con.execute(f"COPY (SELECT 1 AS x) TO '{fake_checkpoint}' (FORMAT parquet)")
    assert all("_delta_log" not in f for f in formats.parquet_files(root))
    assert formats.measure("parquet", root)["data_files"] == 1


def test_reconvert_makes_registrations_stale_until_registered_again(env):
    s, con = env
    convert_parquet(s, con)
    tableformats.register(s, "t", "iceberg")
    tableformats.register(s, "t", "delta")

    # Re-convert sorted differently: same file name (data_0.parquet), different file.
    convert_parquet(s, con, sort_by=["name"])
    ice = tableformats.status(s, "t", "iceberg")
    assert ice.state in ("stale", "broken") and "register again" in ice.detail
    assert tableformats.status(s, "t", "delta").state == "not registered"  # _delta_log went with the old folder

    problems = {}
    _, targets = lakehouse.connect_all(s, problems)
    assert "iceberg" not in targets and "iceberg.t" in problems

    tableformats.register(s, "t", "iceberg")
    assert tableformats.status(s, "t", "iceberg").ok
    check_targets(s, ["iceberg"])


def test_stale_when_files_identical_but_conversion_newer(env):
    s, con = env
    first = convert_parquet(s, con)
    tableformats.register(s, "t", "iceberg")
    # A newer conversion that (pretend) left the same bytes behind is still a different copy.
    catalog.record(s.warehouse, catalog.Conversion(**{**first.__dict__, "id": None}))
    assert tableformats.status(s, "t", "iceberg").state == "stale"


def test_errors_and_lance(env):
    s, con = env
    with pytest.raises(ValueError, match="No Parquet copy"):
        tableformats.register(s, "t", "iceberg")
    with pytest.raises(ValueError, match="already tables"):
        tableformats.register(s, "t", "lance")
    assert tableformats.status(s, "t", "lance").state == "not converted"

    dest = formats.location(s.out_dir, "lance", "t")
    formats.write(con, "SELECT * FROM t", "lance", dest, 1024**3)
    m = formats.measure("lance", dest)
    catalog.record(s.warehouse, catalog.Conversion(
        source_table="t", format="lance", location=str(dest), options={}, rows=ROWS,
        data_files=m["data_files"], data_bytes=m["data_bytes"], file_sizes=m["file_sizes"],
        metadata_files=m["metadata_files"], metadata_bytes=m["metadata_bytes"], write_seconds=0.0))
    st = tableformats.status(s, "t", "lance")
    assert st.ok and st.versions == 1 and st.metadata_files == m["metadata_files"]


def test_iceberg_metadata_counts_only_referenced_files(env):
    s, con = env
    convert_parquet(s, con)
    first = tableformats.register(s, "t", "iceberg")
    st = tableformats.status(s, "t", "iceberg")
    assert st.metadata_files == first.metadata_files and "orphan" not in st.detail
    tableformats.register(s, "t", "iceberg")       # drop + recreate: the dropped table's metadata is removed
    st = tableformats.status(s, "t", "iceberg")
    assert st.metadata_files == first.metadata_files and "orphan" not in st.detail
    meta_dir = Path(st.location.removeprefix("file://")).parent
    assert len(list(meta_dir.iterdir())) == first.metadata_files   # no leftovers with clashing version numbers
    assert formats.measure("parquet", formats.location(s.out_dir, "parquet", "t"))["data_files"] == 1  # data intact
