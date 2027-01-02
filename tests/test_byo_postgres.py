"""A real Postgres with everything TPC-H lacks, through the public API: odd names, uuid, json,
arrays, enums, time zones, an empty table and a partitioned one.

Needs a disposable Postgres whose user may create schemas; skipped without one:

    docker run -d --rm --name pg2lake-test -e POSTGRES_PASSWORD=test -p 55432:5432 postgres:17
    PG2LAKE_TEST_PG=postgresql://postgres:test@localhost:55432/postgres uv run pytest tests/test_byo_postgres.py
"""

import os

import psycopg
import pytest

import pg2lake

URL = os.environ.get("PG2LAKE_TEST_PG")
pytestmark = pytest.mark.skipif(not URL, reason="set PG2LAKE_TEST_PG to a disposable Postgres")

SCHEMA = f"pg2lake_test_{os.getpid()}"
DDL = f"""
CREATE SCHEMA {SCHEMA};
SET search_path = {SCHEMA};
CREATE TYPE status AS ENUM ('new', 'paid');
CREATE TABLE "Order Items" (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), "Status" status, meta jsonb, tags text[],
    price numeric(12, 2), amount numeric, score real, ok boolean, day date, at time, span interval, raw bytea,
    ts timestamp, created_at timestamptz, note varchar(50), ip inet);
INSERT INTO "Order Items" ("Status", meta, tags, price, amount, score, ok, day, at, span, raw, ts, created_at, note, ip)
SELECT (ARRAY['new', 'paid'])[1 + i % 2]::status, jsonb_build_object('n', i), CASE WHEN i % 5 > 0 THEN ARRAY['a', 'b' || i] END,
    i * 1.25, i * 1.2345, i / 7.0, i % 3 = 0, date '2024-01-01' + i % 400, time '08:00' + (i % 600) * interval '1 min',
    i * interval '1 min', decode(md5(i::text), 'hex'), timestamp '2024-01-01' + i * interval '1 min',
    timestamptz '2024-01-01 00:00+00' + i * interval '1 hour', CASE WHEN i % 7 > 0 THEN 'é ' || i END, '10.0.0.1'
FROM generate_series(1, 5000) i;
CREATE TABLE empty_t (id int, v text);
CREATE TABLE empty_items (LIKE "Order Items");
CREATE TABLE events (id bigint, day date) PARTITION BY RANGE (day);
CREATE TABLE events_24 PARTITION OF events FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
INSERT INTO events SELECT i, date '2024-01-01' + i % 300 FROM generate_series(1, 1000) i;
ANALYZE "Order Items"; ANALYZE events;
"""


@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    with psycopg.connect(URL, autocommit=True) as con:
        con.execute(DDL)
    try:
        with pg2lake.connect(URL, schema=SCHEMA, home=tmp_path_factory.mktemp("byo")) as lake:
            # created_at is a timestamptz: partitioning on it must use UTC like Iceberg does
            lake.convert("Order Items", "all", partition_by="created_at", transform="month")
            lake.convert(["empty_t", "events"], "all")
            lake.register(["Order Items", "empty_t", "events"])
            yield lake
    finally:
        with psycopg.connect(URL, autocommit=True) as con:
            con.execute(f"DROP SCHEMA {SCHEMA} CASCADE")


def test_every_copy_of_every_table_matches(lake):
    res = lake.verify(["Order Items", "empty_t", "events"], engines=["duckdb", "clickhouse"])
    assert [r for r in res if not r["ok"]] == []
    assert {r["table"] for r in res} == {"Order Items", "empty_t", "events"}
    assert len(res) == 3 * (3 + 2)                 # DuckDB reads Parquet, Iceberg and Delta, ClickHouse not Delta


def test_an_empty_partitioned_table_of_every_type(lake):
    """Its Parquet file is written differently from the others."""
    lake.convert("empty_items", "parquet", partition_by="created_at", transform="month")
    lake.register("empty_items")
    results = lake.verify("empty_items", engines=["duckdb", "clickhouse"])
    assert len(results) == 5 and [r for r in results if not r["ok"]] == []


def test_changed_types_are_reported(lake):
    r = lake.convert("Order Items", partition_by="created_at", transform="month")[0]
    lake.register("Order Items")                   # the other tests read these too
    assert set(r["conversions"]) == {"id", "Status", "tags", "at", "span", "amount"}
    row = lake.sql('SELECT tags, "at" FROM "Order Items" ORDER BY created_at LIMIT 1', target="parquet")[0]
    assert row == {"tags": '["a","b1"]', "at": "08:01:00"}


def test_queries_match(lake):
    sql = ('SELECT "Status", CAST(DATE_TRUNC(\'month\', created_at) AS DATE) AS m, COUNT(*) AS n, SUM(price) AS p '
           'FROM "Order Items" GROUP BY 1, 2')
    assert {r["match"] for r in lake.query(sql, engines=["duckdb", "clickhouse"], runs=1)} == {"yes", "reference"}


def test_generated_examples_run(lake):
    from pg2lake.query import presets

    ex = presets.for_tables(lake.settings, ["Order Items", "events"])
    assert "Order Items: by Status" in ex and "events: per month" in ex
    for p in ex.values():
        assert {r["match"] for r in lake.query(p["sql"], runs=1)} == {"yes", "reference"}


def test_partitioned_table_size(lake):
    from pg2lake import sources

    assert sources.table_stats(lake.settings, "events")["total_bytes"] > 0


def test_values_swapped_between_rows_are_found(lake):
    """Last: it changes the source. Every total stays the same, on Postgres's side too."""
    with psycopg.connect(URL, autocommit=True) as con:
        con.execute(f"""UPDATE {SCHEMA}."Order Items" o SET price = x.price FROM (
            SELECT id, price FROM {SCHEMA}."Order Items" WHERE price IN (1.25, 2.50)) x
            WHERE o.price IN (1.25, 2.50) AND o.id <> x.id""")
    res = lake.verify("Order Items", engines=["duckdb", "clickhouse"])
    assert len(res) == 3 + 2 and not any(r["ok"] for r in res)
    assert all("2 source rows are not in the copy, 2 copy rows are not in the source" in r["detail"] for r in res)
