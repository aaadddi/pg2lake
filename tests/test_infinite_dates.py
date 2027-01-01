"""Infinite dates, and those outside the years 1 to 9999: exact in Parquet, Iceberg and Delta, and the same in query results.

The second half needs PG2LAKE_TEST_PG (or PG2LAKE_TEST_CDC_PG), a disposable Postgres. Replication: test_cdc_postgres.py.
"""

import os
import uuid
from pathlib import Path

import duckdb
import psycopg
import pytest
from test_early_errors import parquet_copy, settings  # noqa: F401

import pg2lake
from pg2lake.connection.duck import connect
from pg2lake.copies import date_limits, details, lakehouse, tableformats
from pg2lake.doctor import health, maintenance
from pg2lake.query.compare import run_lakehouse
from pg2lake.query.engines import DuckDBEngine
from pg2lake.sources import query as source_query
from pg2lake.sources.postgres.dates import duckdb_text
from pg2lake.verify.rowcheck import RowCheck

PG = os.environ.get("PG2LAKE_TEST_PG") or os.environ.get("PG2LAKE_TEST_CDC_PG")
needs_postgres = pytest.mark.skipif(not PG, reason="set PG2LAKE_TEST_PG")

TYPES = ["date", "timestamp", "timestamptz"]
VALUES = ["infinity", "-infinity", "9999-12-31", "0001-01-01", "20000-02-03", "0044-03-15 (BC)", "2024-01-02"]


def rows_sql(column_type, values=VALUES):
    """A query for a table with these dates, and one NULL. Moments are in UTC, wherever the test runs."""
    if column_type == "timestamptz":
        values = [v if "infinity" in v else f"{v} 00:00:00+00" for v in values]
    return " UNION ALL ".join(f"SELECT {i} AS id, {v} AS v, {i} * 2 AS n" for i, v in
                              enumerate([f"'{v}'::{column_type}" for v in values] + [f"NULL::{column_type}"]))


def texts(con, relation):
    """Every date of a copy as text, in order."""
    return [r[0] for r in con.execute(f"SELECT CAST(v AS VARCHAR) FROM {relation} ORDER BY id").fetchall()]


@pytest.mark.parametrize("column_type", TYPES)
def test_iceberg_and_delta_keep_every_date(settings, column_type):  # noqa: F811
    parquet_copy(settings, rows_sql(column_type))
    for table_format in ("iceberg", "delta"):
        tableformats.register(settings, "t", table_format)
        assert tableformats.status(settings, "t", table_format).ok
    con, _ = lakehouse.connect_all(settings)
    want = texts(con, "parquet.t")
    assert want[:2] == ["infinity", "-infinity"] and want[-1] is None
    for target in ("iceberg", "delta"):
        assert texts(con, f"{target}.t") == want
        # Nothing may be skipped because of a smallest or largest value that is missing.
        for condition, ids in (("v > '9999-12-31'", {0, 4}), ("v < '0001-01-01'", {1, 5}), ("v = 'infinity'", {0}),
                               ("v = '2024-01-02'", {6}), ("v IS NULL", {7})):
            assert {r[0] for r in con.execute(f"SELECT id FROM {target}.t WHERE {condition}").fetchall()} == ids, (target, condition)


def test_only_what_does_not_fit_is_left_out(settings, tmp_path):  # noqa: F811
    """Other columns, and other files, keep the smallest and largest value that let queries skip files."""
    con, folder = duckdb.connect(), tmp_path / "files"
    folder.mkdir()
    con.execute(f"COPY (SELECT 1 AS id, DATE 'infinity' AS v) TO '{folder}/a.parquet'")
    con.execute(f"COPY (SELECT 2 AS id, DATE '2024-01-02' AS v) TO '{folder}/b.parquet'")
    lakehouse.register_table(settings, "t", source_dir=folder)
    table = lakehouse.open_table(settings, "t")
    bounds = {f.path[-9:]: f.bounds for f in health.gather(table).data_files}
    assert set(bounds["a.parquet"]) == {"id"} and set(bounds["b.parquet"]) == {"id", "v"}
    assert len(table.metadata.snapshots) == 1
    assert not [name for name in table.properties if name.startswith(date_limits.METRICS)]


def test_delta_with_odd_names(settings):  # noqa: F811
    parquet_copy(settings, """SELECT DATE 'infinity' AS "a,b", 1 AS "c d", 2 AS "e`f", DATE '2024-01-02' AS g""")
    tableformats.register(settings, "t", "delta")
    con, _ = lakehouse.connect_all(settings)
    assert con.execute("""SELECT isinf("a,b"), "c d", "e`f" FROM delta.t""").fetchall() == [(True, 1, 2)]


def test_delta_with_only_such_a_column(settings):  # noqa: F811
    parquet_copy(settings, "SELECT DATE '-infinity' AS v")
    tableformats.register(settings, "t", "delta")
    con, _ = lakehouse.connect_all(settings)
    assert con.execute("SELECT CAST(v AS VARCHAR) FROM delta.t").fetchall() == [("-infinity",)]


def test_partitioned_by_such_a_column(settings):  # noqa: F811
    """Delta can, because the folder names are text. Iceberg can't, and says which column it is."""
    parquet_copy(settings, rows_sql("date"), "v", "year")
    with pytest.raises(ValueError, match="partitioned by v: that column holds a date that is infinite"):
        tableformats.register(settings, "t", "iceberg")
    assert lakehouse.list_tables(settings) == []
    tableformats.register(settings, "t", "delta")
    con, _ = lakehouse.connect_all(settings)
    assert texts(con, "delta.t") == texts(con, "parquet.t")


@pytest.mark.parametrize("column_type", TYPES)
def test_the_doctor_keeps_every_date(settings, column_type):  # noqa: F811
    """A rewrite, checked by the fingerprint before and after it. Its settings for these dates don't stay in the table."""
    parquet_copy(settings, rows_sql(column_type))
    tableformats.register(settings, "t", "iceberg")
    con, _ = lakehouse.connect_all(settings)
    want = texts(con, "iceberg.t")
    rewrite = maintenance.Action("rewrite", "", "", {"target_file_size": 1024**2, "sort_by": "v"})
    done = maintenance.apply(settings, "t", [rewrite])
    assert done.verified and not done.rolled_back, done.verify_message
    con, _ = lakehouse.connect_all(settings)
    assert texts(con, "iceberg.t") == want
    assert not [p for p in lakehouse.open_table(settings, "t").properties if p.startswith(date_limits.METRICS)]


@pytest.mark.parametrize("column_type", TYPES)
def test_results_tell_infinity_from_the_last_day(column_type):
    con = connect()
    con.execute(f"CREATE TABLE t AS {rows_sql(column_type)}")
    found = run_lakehouse(con, "SELECT v, id, v FROM t ORDER BY id DESC -- a comment", runs=1)
    assert found.error is None and found.columns == ["v", "id", "v"]
    first, last = found.rows[-1], found.rows[-2]
    assert first == ("infinity", 0, "infinity") and last == ("-infinity", 1, "-infinity")
    assert str(found.rows[-3][0]).startswith("9999-12-31") and str(found.rows[-4][0]).startswith("0001-01-01")
    assert con.execute("SELECT 1").fetchall() == [(1,)]


def test_every_date_is_asked_about_when_the_query_runs_again():
    """`b` is an ordinary date the first time, and infinite the second time."""
    con = connect()
    con.execute("CREATE SEQUENCE runs")
    found = run_lakehouse(con, """SELECT DATE '0001-01-01' AS a, CASE WHEN nextval('runs') > 1 THEN DATE 'infinity' ELSE DATE '2024-01-02' END
                                  AS b, TIMESTAMP_NS '2024-01-02' AS c, [DATE '2024-01-02'] AS d""", runs=1)
    assert found.error is None and found.rows[0][1] == "infinity"


@pytest.mark.parametrize("column_type", TYPES)
def test_arrays(column_type):
    """Also in arrays of arrays, of a fixed size, and with NULLs."""
    con = connect()
    found = run_lakehouse(con, f"""SELECT [v, NULL, '9999-12-31'::{column_type}] AS a, [[v], NULL, []] AS b, [v]::{column_type}[1] AS c,
                                   NULL::{column_type}[] AS d, [1] AS e FROM (SELECT '-infinity'::{column_type} AS v)""", runs=1)
    assert found.error is None, found.error
    a, b, c, d, e = found.rows[0]
    assert a[:2] == ["-infinity", None] and str(a[2]).startswith("9999-12-31")
    assert b == [["-infinity"], None, []] and list(c) == ["-infinity"] and d is None and e == [1]


def test_long_results_with_infinity(monkeypatch):
    monkeypatch.setattr("pg2lake.query.compare.MAX_ROWS", 10)
    con = duckdb.connect()
    found = run_lakehouse(con, "SELECT DATE 'infinity' AS v FROM range(50000)", runs=1)
    assert found.truncated and found.rows == [("infinity",)] * 10
    assert con.execute("SELECT 1").fetchall() == [(1,)]


@pytest.mark.parametrize("postgres, duck", [
    ("0044-03-15 BC", "0044-03-15 (BC)"), ("0044-03-15 10:00:00.5 BC", "0044-03-15 (BC) 10:00:00.5"),
    ("0044-03-15 10:00:00+00 BC", "0044-03-15 (BC) 10:00:00+00"), ("infinity", "infinity"), ("2024-01-02 10:00:00", "2024-01-02 10:00:00")])
def test_the_text_of_old_dates(postgres, duck):
    assert duckdb_text(postgres) == duck


# ---------------------------------------------------------------- with a real Postgres

@pytest.fixture
def lake(tmp_path):
    """(lake, run) for a new schema with a table for each type."""
    name = f"inf_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(PG, autocommit=True) as con:
        con.execute(f"CREATE SCHEMA {name}; SET search_path = {name}")
        for t in TYPES:
            values = ", ".join(f"({i}, '{v.replace(' (BC)', ' BC')}')" for i, v in enumerate(VALUES))
            con.execute(f"CREATE TABLE t_{t} (id int PRIMARY KEY, v {t}); INSERT INTO t_{t} VALUES {values}, (99, NULL)")
        with pg2lake.connect(url=PG, schema=name, home=tmp_path) as opened:
            yield opened, con.execute
        con.execute(f"DROP SCHEMA {name} CASCADE")


@needs_postgres
@pytest.mark.parametrize("column_type", TYPES)
def test_verify(lake, column_type):
    """It passes on a correct copy, and finds an infinite date that became the last day there is."""
    lake, run = lake
    table = f"t_{column_type}"
    lake.convert([table])
    lake.register([table])
    found = lake.verify([table])
    assert {r["target"]: r["status"] for r in found} == dict.fromkeys([r["target"] for r in found], "matched"), found
    assert len(found) == 3
    path = next(Path(lake.settings.out_dir).rglob("*.parquet"))
    stand_in = "9999-12-31" if column_type == "date" else "9999-12-31 23:59:59.999999"
    with duckdb.connect() as con:
        con.execute(f"CREATE TABLE changed AS SELECT * REPLACE (CASE WHEN id = 0 THEN '{stand_in}'::{column_type} ELSE v END AS v) "
                    f"FROM '{path}'")
        con.execute(f"COPY changed TO '{path}' (FORMAT parquet)")
    with RowCheck(lake.settings, table) as check:
        assert check.check("parquet")[0] == "different"
    assert lake.verify([table], targets=["parquet"])[0]["status"] == "different"


@needs_postgres
@pytest.mark.parametrize("column_type", TYPES)
def test_the_same_query_everywhere(lake, column_type):
    lake, _ = lake
    table = f"t_{column_type}"
    lake.convert([table])
    lake.register([table])
    for sql in (f"SELECT * FROM {table} ORDER BY id", f"SELECT MIN(v), MAX(v) FROM {table}", f"SELECT id FROM {table} WHERE v > '9999-12-31'",
                f"SELECT ARRAY_AGG(v ORDER BY id) FROM {table}"):
        found = lake.query(sql, runs=1)
        assert len(found) == 4 and not [r for r in found if r["match"] not in ("yes", "reference")], (sql, found)
        places = source_query.run_places(lake.settings, DuckDBEngine(lake.settings), sql, ["source", "parquet"], runs=1)
        assert places[1].same, places[1].note
    assert lake.sql(f"SELECT v FROM {table} WHERE id = 0") == [{"v": "infinity"}]


@needs_postgres
def test_the_preview_shows_them(lake):
    lake, _ = lake
    lake.convert(["t_date"])
    duck = DuckDBEngine(lake.settings)
    copy = next(c for c in details.list_copies(lake.settings, "t_date", duck) if c.format == "parquet")
    shown = details.preview(duck, copy).to_pydict()
    assert shown["v"][:2] == ["infinity", "-infinity"] and shown["id"][:2] == [0, 1]


@needs_postgres
def test_another_way_to_write_dates(lake, monkeypatch):
    """The server's DateStyle must not make a correct copy look different."""
    lake, _ = lake
    monkeypatch.setenv("PGOPTIONS", "-c datestyle=German,DMY")
    lake.convert(["t_date"])
    assert {r["match"] for r in lake.query("SELECT * FROM t_date", runs=1)} == {"reference", "yes"}
