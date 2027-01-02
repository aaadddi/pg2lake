"""Queries on a real source and its copies, and the Tables page that runs them.

Needs PG2LAKE_TEST_PG (or PG2LAKE_TEST_CDC_PG) and PG2LAKE_TEST_MYSQL, disposable databases; each half is skipped without.
"""

import os
import uuid

import duckdb
import psycopg
import pytest
from test_app_cdc import click
from test_app_history import metrics, open_page

import pg2lake
from pg2lake import sources
from pg2lake.connection.config import make_settings
from pg2lake.query.engines import DuckDBEngine
from pg2lake.sources import query as source_query
from pg2lake.sources.query import SOURCE

PG = os.environ.get("PG2LAKE_TEST_PG") or os.environ.get("PG2LAKE_TEST_CDC_PG")
MYSQL = os.environ.get("PG2LAKE_TEST_MYSQL")

POSTGRES_TABLE = """
CREATE TYPE mood AS ENUM ('ok', 'bad');
CREATE TABLE "Odd one" (id bigint PRIMARY KEY, n numeric(12,2), r real, d double precision, b boolean, t text, c char(5), j json,
  jb jsonb, u uuid, a int[], ta text[], m mood, tm time, tz timestamptz, ts timestamp, dt date, i interval, by bytea, ip inet,
  "order" int);
INSERT INTO "Odd one" SELECT g, g * 1.5, g / 3.0, g / 7.0, g % 2 = 0, 'é ' || g, 'ab', '{"b": 1,"a":[1,2]}', '{"b": 1.50,"a":null}',
  gen_random_uuid(), ARRAY[g, 2], ARRAY['x', 'y"z'], 'ok', '10:11:12', now(), now(), '2026-01-01', '1 year 2 mons 3 days 04:05:06',
  '\\x00ff', '10.0.0.1', g FROM generate_series(1, 300) g;
INSERT INTO "Odd one" (id) VALUES (1000);
CREATE TABLE plain (a int); INSERT INTO plain VALUES (1), (1);"""

MYSQL_TABLE = ["""CREATE TABLE `Odd one` (id int unsigned PRIMARY KEY, b tinyint(1), d decimal(10,2), f float, db double, ts timestamp NULL,
  dt datetime(3), dd date, tm time, y year, s varchar(20), ch char(5), j json, u bigint unsigned, bl blob, bi bit(3),
  e enum('a','b'), st set('x','y'), tx text, `order` int)""",
               """INSERT INTO `Odd one` VALUES (1, 5, 1.5, 0.1, 0.1, '2026-01-01 10:00:00', '2026-01-01 10:00:00.123', '2026-01-02',
  '10:11:12', 2026, 'é', 'ab', '{"b": 1, "a": [1, 2]}', 18446744073709551615, x'00ff', b'101', 'a', 'x,y', 'it''s', 3)""",
               "INSERT INTO `Odd one` (id) VALUES (2)", "CREATE TABLE plain (a int)", "INSERT INTO plain VALUES (1), (1)"]


@pytest.fixture(params=["postgres", "mysql"])
def shop(request, tmp_path):
    """(lake, run) for a new schema with two tables in it. `run` changes the source."""
    name = f"q_{uuid.uuid4().hex[:8]}"
    if request.param == "postgres":
        if not PG:
            pytest.skip("set PG2LAKE_TEST_PG")
        with psycopg.connect(PG, autocommit=True) as con:
            con.execute(f"CREATE SCHEMA {name}; SET search_path = {name}; {POSTGRES_TABLE}")
            yield pg2lake.connect(url=PG, schema=name, home=tmp_path), con.execute
            con.execute(f"DROP SCHEMA {name} CASCADE")
        return
    if not MYSQL:
        pytest.skip("set PG2LAKE_TEST_MYSQL")
    from pg2lake.connection.duck import connect
    from pg2lake.sources.mysql import source as mysql

    lake = pg2lake.connect(url=MYSQL, schema=name, home=tmp_path, kind="mysql")
    with connect() as con:
        mysql.attach(con, lake.settings, read_only=False)

        def run(sql):
            """One statement on the server, in the test's database."""
            con.execute("CALL mysql_execute('src', ?)", [sql.replace("`Odd one`", f"{name}.`Odd one`").replace(" plain", f" {name}.plain")])

        run(f"CREATE DATABASE {name}")
        try:
            for statement in MYSQL_TABLE:
                run(statement)
            yield lake, run
        finally:
            run(f"DROP DATABASE {name}")


def test_every_type_is_the_same_in_a_copy(shop):
    lake, _ = shop
    lake.convert(["Odd one"])
    lake.register(["Odd one"], "delta")
    s, duck = lake.settings, DuckDBEngine(lake.settings)
    columns = sources.table_schema(s, "Odd one")
    assert [c.name for c in columns if c.key] == ["id"] and not columns[0].nullable and columns[1].nullable
    starter = source_query.starter_query(s, "Odd one", columns)
    assert "ORDER BY id" in starter
    table = source_query.quote(s, "Odd one")
    for sql in [starter, *(f"SELECT {source_query.quote(s, c.name)} FROM {table}" for c in columns)]:
        source, *others = source_query.run_places(s, duck, sql, ["parquet", SOURCE, "delta"], runs=1)
        assert source.place == SOURCE and source.result.error is None, source.result.error
        assert [(r.same, r.result.error) for r in others] == [(True, None)] * 2, (sql, [r.note for r in others])
    duck.close()


def test_differences_and_failures_are_told_apart(shop):
    lake, run = shop
    lake.convert(["Odd one"], formats=["parquet"])
    s, duck = lake.settings, DuckDBEngine(lake.settings)
    table = source_query.quote(s, "Odd one")
    both = lambda sql: source_query.run_places(s, duck, sql, [SOURCE, "parquet"], runs=1)  # noqa: E731
    run(f'UPDATE {table} SET {source_query.quote(s, "order")} = 4 WHERE id = 1')
    changed = both(f"SELECT id, {source_query.quote(s, 'order')} FROM {table}")[1]
    assert changed.same is False and "First difference" in changed.note
    assert both(f"SELECT nope FROM {table}")[1].same is None
    assert "no copy" in both("SELECT * FROM plain")[1].result.error and not both("SELECT * FROM plain")[0].result.error
    many = both("SELECT 1 FROM " + ", ".join(f"{'(SELECT 1 AS x UNION ALL SELECT 2) '}t{i}" for i in range(14)))
    assert many[1].same is None and "aren't compared" in many[1].note
    duck.close()


def test_nothing_can_be_written(shop):
    lake, _ = shop
    s = lake.settings
    table = source_query.quote(s, "Odd one")
    for sql in (f"DELETE FROM {table}", f"SELECT 1; DELETE FROM {table}", f"SELECT * FROM {table} FOR UPDATE",
                f"WITH x AS (DELETE FROM {table} RETURNING id) SELECT * FROM x"):
        assert source_query.run_source(s, sql).error, sql
    assert source_query.count_rows(s, ["Odd one"])["Odd one"][1]


def test_a_slow_query_is_stopped(shop):
    sleep = "pg_sleep(20)" if shop[0].settings.kind == "postgres" else "sleep(20)"
    import time

    start = time.monotonic()
    source_query.run_source(shop[0].settings, f"WITH a AS (SELECT 1) SELECT {sleep} FROM a", timeout_s=1)
    assert time.monotonic() - start < 8


def test_counts(shop):
    s = shop[0].settings
    exact = source_query.count_rows(s, ["Odd one", "plain"])
    assert exact["plain"] == (2, True) and exact["Odd one"][1]
    estimated = source_query.count_rows(s, ["Odd one", "plain"], quick_bytes=-1)
    assert not any(known for _, known in estimated.values())
    assert source_query.starter_query(s, "plain", sources.table_schema(s, "plain")).startswith("SELECT COUNT(*)")


def test_the_tables_page(shop, press):
    lake, run = shop
    lake.convert(["Odd one"], formats=["parquet"])
    at = open_page(lake.settings, "tables")
    assert at.dataframe[0].value[["table", "copies"]].values.tolist() == [["Odd one", 1], ["plain", 0]]
    assert at.dataframe[0].value["rows"].tolist()[1] == "2"
    press(at)
    count = "301" if lake.settings.kind == "postgres" else "2"
    assert metrics(at)["Rows"] == count and metrics(at)["Copies"] == "1"
    assert at.dataframe[0].value["column"].tolist()[0] == "id" and len(at.dataframe) == 3       # columns, rows, copies
    at.toggle(key="table_show_columns").set_value(False).run()
    at.toggle(key="table_show_rows").set_value(False).run()
    assert not at.exception and len(at.dataframe) == 1

    click(at, "Run and compare")
    assert metrics(at)["Results"] == "Same" and not at.error and not at.warning
    assert at.dataframe[0].value["result"].tolist() == ["reference", "same"]
    run(f"DELETE FROM {source_query.quote(lake.settings, 'Odd one')} WHERE id = 1")
    click(at, "Run and compare")
    assert metrics(at)["Results"] == "Different" and at.warning and "The data changed" in "".join(m.value for m in at.markdown)

    at.multiselect[0].set_value([SOURCE]).run()
    at.text_area[0].input("SELECT nope").run()
    click(at, "Run")
    assert "nope" in at.error[0].value
    at.text_area[0].input("SELECT 1 AS a, 2 AS a").run()
    click(at, "Run")
    assert not at.error and not at.exception and "1 row in" in "".join(c.value for c in at.caption)

    click(at, "All tables")
    press(at, 1)
    assert at.text_area[0].value.startswith("SELECT COUNT(*)") and any(b.label == "Make a copy" for b in at.button)


def test_quoted_names():
    s = make_settings("postgresql://x@localhost/x")
    assert [source_query.quote(s, n) for n in ("orders", "order", "Odd", 'a"b', "by")] == \
        ["orders", '"order"', '"Odd"', '"a""b"', '"by"']
    assert duckdb.sql(f"SELECT 1 AS {source_query.quote(s, 'select')}").columns == ["select"]
