"""ClickHouse (chDB) reads the same copies as DuckDB and gets exactly the same answers.

No Postgres needed: the copies are written from a DuckDB table, and DuckDB's answer on
the source table is the reference.
"""

from decimal import Decimal

import duckdb
import pytest

from pg2lake.copies import formats
from pg2lake.query.engines import ClickHouseEngine, DuckDBEngine
from pg2lake.query.runner import all_keys, make_key, split_key, target_label, unsupported_keys

pytest.importorskip("chdb")

from lake_fixture import CHECK, ODD_NAMES, ROWS, build_lake


@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("lake")
    s, expected = build_lake(tmp / "out", tmp / "warehouse", odd_names=True)
    engines = {"duckdb": DuckDBEngine(s), "clickhouse": ClickHouseEngine(s)}
    yield s, engines, expected


def test_clickhouse_targets_and_unsupported(lake):
    _, engines, _ = lake
    ch = engines["clickhouse"]
    assert sorted(ch.targets) == ["iceberg", "parquet"]
    assert set(ch.unsupported) == {"delta"}
    keys = all_keys(engines)
    assert "clickhouse:parquet" in keys and "parquet" in keys and "clickhouse:delta" not in keys
    unsup = unsupported_keys(engines, ["delta", "parquet"])
    assert set(unsup) == {"clickhouse:delta"}


@pytest.mark.parametrize("target", ["parquet", "iceberg"])
def test_clickhouse_matches_source_exactly(lake, target):
    _, engines, expected = lake
    r = engines["clickhouse"].run(CHECK, target, runs=1)
    assert r.error is None, r.error
    n, ids, prices, d0, d1, names = r.rows[0]
    assert (n, ids, Decimal(prices), d0, d1, names) == expected


@pytest.mark.parametrize("engine", ["duckdb", "clickhouse"])
def test_copies_keep_any_column_name(lake, engine):
    r = lake[1][engine].run('SELECT * FROM "odd" WHERE "a b" = 1', "parquet", runs=1)
    assert r.error is None, r.error
    assert r.columns == ODD_NAMES and r.rows == [tuple(range(len(ODD_NAMES)))]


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
        from pg2lake.copies.lakehouse import get_catalog

        snap = get_catalog(s).load_table(("public", "t")).current_snapshot().snapshot_id
        assert f"iceberg_snapshot_id = {snap}" in ddl


def test_keys_and_labels():
    assert split_key("delta") == ("duckdb", "delta") and split_key("clickhouse:parquet") == ("clickhouse", "parquet")
    assert make_key("duckdb", "delta") == "delta" and make_key("clickhouse", "parquet") == "clickhouse:parquet"
    assert target_label("clickhouse:iceberg") == "Iceberg (Parquet) · ClickHouse"
    assert target_label("parquet") == "Parquet"
    assert target_label("vortex") == "Vortex"                      # benchmarks saved by earlier versions


def test_clickhouse_leaves_cwd_alone(lake):
    import os

    _, engines, _ = lake
    before = os.getcwd()
    engines["clickhouse"].run("SELECT count(*) FROM t", "iceberg", runs=1)
    engines["clickhouse"].run("SELECT nope FROM t", "iceberg", runs=1)   # errors restore it too
    assert os.getcwd() == before


def test_spark_mounts_understands_docker_desktop_paths(monkeypatch):
    import json
    import subprocess

    from pg2lake.query import engines

    mounts = [{"Type": "bind", "Source": "/host_mnt/Users/me/out", "Destination": "/Users/me/out"},
              {"Type": "bind", "Source": "/Users/me/warehouse", "Destination": "/Users/me/warehouse"},
              {"Type": "bind", "Source": "/Users/me/x", "Destination": "/other"},
              {"Type": "volume", "Source": "/var/v", "Destination": "/var/v"}]
    monkeypatch.setattr(subprocess, "run", lambda *a, **k: subprocess.CompletedProcess(a, 0, json.dumps(mounts), ""))
    assert engines.spark_mounts() == ["/Users/me/out", "/Users/me/warehouse"]


def test_clickhouse_survives_a_module_reload():
    """Streamlit reloads edited modules; the embedded server allows only one session per process."""
    import subprocess
    import sys

    code = ("import importlib, pg2lake.query.engines as e; a = e._ch_session(); importlib.reload(e); "
            "assert e._ch_session() is a")
    subprocess.run([sys.executable, "-c", code], check=True, timeout=60)
