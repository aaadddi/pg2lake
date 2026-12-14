"""ClickHouse (chDB) reads the same copies as DuckDB and gets exactly the same answers.

No Postgres needed: the copies are written from a DuckDB table, and DuckDB's answer on
the source table is the reference.
"""

from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from pg2lake import catalog, formats, tableformats
from pg2lake.config import Settings
from pg2lake.engines import ClickHouseEngine, DuckDBEngine
from pg2lake.export import PART_COL, source_query
from pg2lake.runner import all_keys, make_key, split_key, target_label, unsupported_keys

pytest.importorskip("chdb")

ROWS = 30_000
SOURCE = f"""
CREATE TABLE t AS
SELECT range::BIGINT AS id,
       (range * 1.25)::DECIMAL(15, 2) AS price,
       DATE '1992-01-01' + (range % 2500)::INTEGER AS day,
       CASE WHEN range % 11 = 0 THEN NULL ELSE 'name ' || (range % 97) END AS name
FROM range({ROWS})
"""
CHECK = "SELECT count(*) AS n, sum(id) AS ids, sum(price) AS prices, min(day) AS d0, max(day) AS d1, count(name) AS names FROM t"


@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("lake")
    s = Settings(pg_dsn="", pg_schema="public", home=tmp, out_dir=tmp / "out",
                 warehouse=tmp / "warehouse", namespace="public")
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
    expected = con.execute(CHECK).fetchall()[0]
    engines = {"duckdb": DuckDBEngine(s), "clickhouse": ClickHouseEngine(s)}
    yield s, engines, expected


def test_clickhouse_targets_and_unsupported(lake):
    _, engines, _ = lake
    ch = engines["clickhouse"]
    assert sorted(ch.targets) == ["arrow", "avro", "iceberg", "orc", "parquet"]
    assert set(ch.unsupported) == {"lance", "vortex", "delta"}
    keys = all_keys(engines)
    assert "clickhouse:parquet" in keys and "parquet" in keys and "clickhouse:lance" not in keys
    unsup = unsupported_keys(engines, ["lance", "delta", "parquet"])
    assert set(unsup) == {"clickhouse:lance", "clickhouse:delta"}


@pytest.mark.parametrize("target", ["parquet", "orc", "avro", "arrow", "iceberg"])
def test_clickhouse_matches_source_exactly(lake, target):
    _, engines, expected = lake
    r = engines["clickhouse"].run(CHECK, target, runs=1)
    assert r.error is None, r.error
    n, ids, prices, d0, d1, names = r.rows[0]
    assert (n, ids, Decimal(prices), d0, d1, names) == expected


def test_both_engines_agree_on_every_shared_target(lake):
    _, engines, expected = lake
    for target in engines["clickhouse"].targets:
        a = engines["duckdb"].run(CHECK, target, runs=1)
        b = engines["clickhouse"].run(CHECK, target, runs=1)
        assert a.rows[0] == expected
        assert tuple(Decimal(v) if isinstance(v, (int, Decimal)) else v for v in b.rows[0]) == \
            tuple(Decimal(v) if isinstance(v, (int, Decimal)) else v for v in expected)


def test_select_star_has_no_partition_column_and_skips_delta_log(lake):
    s, engines, _ = lake
    # The Parquet folder is partitioned and also holds _delta_log/ (with a .parquet checkpoint).
    root = formats.location(s.out_dir, "parquet", "t")
    duckdb.connect().execute(f"COPY (SELECT 1 AS junk) TO '{root}/_delta_log/00000000000000000010.checkpoint.parquet'")
    for name in ("duckdb", "clickhouse"):
        r = engines[name].run("SELECT * FROM t WHERE id = 42", "parquet", runs=1)
        assert r.error is None and r.columns == ["id", "price", "day", "name"], (name, r.columns)
        assert len(r.rows) == 1
    # ClickHouse's views were created before the checkpoint; a fresh engine must ignore it too.
    fresh = ClickHouseEngine(s)   # a second engine in the same process (what "Reload datasets" does)
    assert fresh.run("SELECT count(*) FROM t", "parquet", runs=1).rows[0][0] == ROWS


def test_iceberg_view_pins_current_snapshot(lake):
    s, _, _ = lake
    ch = ClickHouseEngine(s)
    if True:
        ddl = ch.session.query("SHOW CREATE TABLE iceberg.t", "TSVRaw").bytes().decode()
        assert ch.run("SELECT count(*) FROM t", "iceberg", runs=1).rows[0][0] == ROWS   # warehouse outside cwd
        from pg2lake.lakehouse import get_catalog

        snap = get_catalog(s).load_table(("public", "t")).current_snapshot().snapshot_id
        assert f"iceberg_snapshot_id = {snap}" in ddl


def test_keys_and_labels():
    assert split_key("orc") == ("duckdb", "orc") and split_key("clickhouse:orc") == ("clickhouse", "orc")
    assert make_key("duckdb", "orc") == "orc" and make_key("clickhouse", "orc") == "clickhouse:orc"
    assert target_label("clickhouse:iceberg") == "Iceberg (Parquet) · ClickHouse"
    assert target_label("vortex") == "Vortex"


def test_clickhouse_leaves_cwd_alone(lake):
    import os

    _, engines, _ = lake
    before = os.getcwd()
    engines["clickhouse"].run("SELECT count(*) FROM t", "iceberg", runs=1)
    engines["clickhouse"].run("SELECT nope FROM t", "iceberg", runs=1)   # errors restore it too
    assert os.getcwd() == before
