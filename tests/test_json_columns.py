"""JSON columns keep their exact text in every table made from the Parquet copy.

DuckDB marks a column of its own type JSON in the Parquet file, and PyIceberg refuses such a file (issue 28). Postgres's and
MySQL's json columns arrive as text; the real servers here show that it stays that way. Amazon Redshift's SUPER does arrive
as JSON, and there is no server to test that on, so a DuckDB table stands in for it.
"""

import os

import duckdb
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import pg2lake
from pg2lake.connection.config import Settings
from pg2lake.copies import catalog, formats, lakehouse, tableformats
from pg2lake.copies.export import portable_columns, source_query
from pg2lake.sources.mysql import source as mysql

PG, MYSQL = os.environ.get("PG2LAKE_TEST_PG"), os.environ.get("PG2LAKE_TEST_MYSQL")
NAME = f"pg2lake_json_{os.getpid()}"

# Spaces, the order of keys, repeated keys, long numbers, and a JSON null next to a missing value.
DOCUMENTS = ['{"b":1,  "a": 1.50}', '{"a":1,"a":2}', "123456789012345678901234567890", "1e400", '"é \\u0041"', "[]", "null", None]
TARGETS = ("parquet", "iceberg", "delta")


def texts(settings, column="j"):
    """{target: the column's values by id}, as DuckDB reads each copy of table t."""
    con, _ = lakehouse.connect_all(settings)
    with con:
        return {target: [r[0] for r in con.execute(f'SELECT {column} FROM {target}."t" ORDER BY id').fetchall()] for target in TARGETS}


def test_a_column_that_duckdb_types_as_json(tmp_path):
    """It becomes text with the same characters, can be registered, and the change is reported."""
    settings = Settings(dsn="", schema="public", home=tmp_path, out_dir=tmp_path / "out", warehouse=tmp_path / "warehouse",
                        namespace="public")
    con = duckdb.connect()
    con.execute("CREATE TABLE t (id INTEGER, j JSON)")
    con.executemany("INSERT INTO t VALUES (?, ?)", list(enumerate(DOCUMENTS)))
    convert, notes = portable_columns(con, "t", {"id": "integer", "j": "super"})
    assert notes == {"j": "super → JSON text"}

    place = formats.location(settings.out_dir, "parquet", "t")
    rows = formats.write(con, source_query("t", None, "month", None, convert), "parquet", place, 1024**2)
    assert [pq.read_schema(f).field("j").type for f in formats.parquet_files(place)] == [pa.string()]
    m = formats.measure("parquet", place)
    catalog.record(settings.warehouse, catalog.Conversion(
        source_table="t", format="parquet", location=str(place), options={}, rows=rows, data_files=m["data_files"],
        data_bytes=m["data_bytes"], file_sizes=m["file_sizes"], metadata_files=0, metadata_bytes=0, write_seconds=0.0))
    for table_format in ("iceberg", "delta"):
        tableformats.register(settings, "t", table_format)
    assert texts(settings) == dict.fromkeys(TARGETS, DOCUMENTS)


def check_copies(lake, expected):
    """Convert and register table t: every copy must match, and hold exactly the text that the server gives."""
    lake.convert("t", "parquet")
    lake.register("t")
    results = lake.verify("t", engines=["duckdb", "clickhouse"])
    assert results and [r for r in results if not r["ok"]] == []
    for column, values in expected.items():
        assert texts(lake.settings, column) == dict.fromkeys(TARGETS, values), column


@pytest.mark.skipif(not PG, reason="set PG2LAKE_TEST_PG to a disposable Postgres")
def test_postgres(tmp_path):
    """json keeps its text as it was written, and jsonb as Postgres shows it."""
    with psycopg.connect(PG, autocommit=True) as con:
        con.execute(f"CREATE SCHEMA {NAME}")
        try:
            con.execute(f"CREATE TABLE {NAME}.t (id int PRIMARY KEY, j json, jb jsonb)")
            for i, document in enumerate(DOCUMENTS):
                con.execute(f"INSERT INTO {NAME}.t VALUES (%s, %s::json, %s::jsonb)", [i, document, document])
            rows = con.execute(f"SELECT j::text, jb::text FROM {NAME}.t ORDER BY id").fetchall()
            assert [r[0] for r in rows] == DOCUMENTS
            with pg2lake.connect(PG, schema=NAME, home=tmp_path) as lake:
                check_copies(lake, {"j": DOCUMENTS, "jb": [r[1] for r in rows]})
        finally:
            con.execute(f"DROP SCHEMA {NAME} CASCADE")


@pytest.mark.skipif(not MYSQL, reason="set PG2LAKE_TEST_MYSQL to a disposable MySQL")
def test_mysql(tmp_path):
    """MySQL shows a JSON value in its own way, and MariaDB as it was written. 1e400 is left out: too large for MySQL."""
    pymysql = pytest.importorskip("pymysql")
    login = mysql._parse(MYSQL)
    con = pymysql.connect(host=login["host"], port=int(login.get("port", mysql.DEFAULT_PORT)), user=login["user"],
                          password=login.get("password", ""), autocommit=True, charset="utf8mb4")
    with con, con.cursor() as cursor:
        cursor.execute(f"CREATE DATABASE {NAME}")
        try:
            cursor.execute(f"CREATE TABLE {NAME}.t (id INT PRIMARY KEY, j JSON)")
            cursor.executemany(f"INSERT INTO {NAME}.t VALUES (%s, %s)", list(enumerate(d for d in DOCUMENTS if d != "1e400")))
            cursor.execute(f"SELECT j FROM {NAME}.t ORDER BY id")
            expected = [r[0] for r in cursor.fetchall()]
            with pg2lake.connect(MYSQL, schema=NAME, kind="mysql", home=tmp_path) as lake:
                check_copies(lake, {"j": expected})
        finally:
            cursor.execute(f"DROP DATABASE {NAME}")
