"""Spark (Docker, Spark Connect) reads the copies and gets exactly the known answers.

Skipped unless the Spark container is running (`docker compose up -d spark`). The container
only sees the repository's out/ and warehouse/, so the fixture is written to throwaway folders
inside them and removed afterwards.
"""

import os
import shutil
from decimal import Decimal
from pathlib import Path

import pytest

from pg2lake.query.engines import spark_reachable

pytest.importorskip("pyspark.sql.connect")
if not spark_reachable():
    pytest.skip("Spark is not running (docker compose up -d spark)", allow_module_level=True)

from pg2lake.query.engines import SparkEngine  # noqa: E402
from pg2lake.query.runner import all_keys, unsupported_keys  # noqa: E402

from lake_fixture import CHECK, ODD_NAMES, ROWS, build_lake  # noqa: E402

REPO = Path(__file__).resolve().parent.parent


@pytest.fixture(scope="module")
def spark_lake():
    tag = f"pg2lake-test-{os.getpid()}"
    out, wh = REPO / "out" / tag, REPO / "warehouse" / tag
    try:
        s, expected = build_lake(out, wh, odd_names=True)
        yield s, SparkEngine(s), expected
    finally:
        shutil.rmtree(out, ignore_errors=True)
        shutil.rmtree(wh, ignore_errors=True)


def test_spark_targets(spark_lake):
    _, eng, _ = spark_lake
    assert sorted(eng.targets) == ["avro", "delta", "iceberg", "orc", "parquet"]
    assert set(eng.unsupported) == {"arrow", "lance", "vortex"}
    engines = {"spark": eng}
    assert "spark:delta" in all_keys(engines)
    assert set(unsupported_keys(engines, ["arrow", "parquet"])) == {"spark:arrow"}


@pytest.mark.parametrize("target", ["parquet", "orc", "avro", "iceberg", "delta"])
def test_spark_matches_source_exactly(spark_lake, target):
    _, eng, expected = spark_lake
    r = eng.run(CHECK, target, runs=1)
    assert r.error is None, r.error
    n, ids, prices, d0, d1, names = r.rows[0]
    assert (n, ids, Decimal(prices), d0, d1, names) == expected


def test_spark_keeps_any_avro_column_name(spark_lake):
    r = spark_lake[1].run('SELECT * FROM "odd" WHERE "a b" = 1', "avro", runs=1)
    assert r.error is None, r.error
    assert r.columns == ODD_NAMES and r.rows == [tuple(range(len(ODD_NAMES)))]


def test_spark_hides_partition_column_and_quotes_like_postgres(spark_lake):
    _, eng, _ = spark_lake
    for target in ("parquet", "delta"):     # both partitioned by year folders
        r = eng.run('SELECT * FROM "t" WHERE "id" = 42', target, runs=1)
        assert r.error is None, r.error
        assert r.columns == ["id", "price", "day", "name"] and len(r.rows) == 1


def test_switching_targets_repoints_views(spark_lake):
    _, eng, _ = spark_lake
    a = eng.run("SELECT count(*) FROM t", "orc", runs=1)
    b = eng.run("SELECT count(*) FROM t", "iceberg", runs=1)
    assert a.rows == b.rows == [(ROWS,)]
    assert eng.run("SELECT nope FROM t", "avro", runs=1).error           # errors are reported...
    assert eng.run("SELECT count(*) FROM t", "avro", runs=1).rows == [(ROWS,)]   # ...and it recovers
