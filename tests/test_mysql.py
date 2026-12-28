"""A real MySQL / MariaDB through the public API: convert, register, verify. Skipped without one:

    docker run -d --rm --name pg2lake-test-mysql -e MARIADB_ROOT_PASSWORD=test -p 53306:3306 mariadb:11
    PG2LAKE_TEST_MYSQL="host=127.0.0.1 port=53306 user=root password=test" uv run pytest tests/test_mysql.py

or, for MySQL itself: -e MYSQL_ROOT_PASSWORD=test ... mysql:8.4
"""

import datetime as dt
import os
from urllib.parse import quote

import duckdb
import pytest

import pg2lake
from pg2lake.copies import catalog
from pg2lake.sources.mysql import source as mysql

URL = os.environ.get("PG2LAKE_TEST_MYSQL")
pytestmark = pytest.mark.skipif(not URL, reason="set PG2LAKE_TEST_MYSQL to a disposable MySQL")
DB = f"pg2lake_test_{os.getpid()}"


def _run(*statements):
    con = duckdb.connect()
    con.execute("INSTALL mysql; LOAD mysql")
    con.execute(f"ATTACH '{URL} database=mysql' AS m (TYPE mysql)")
    for s in statements:
        con.execute("CALL mysql_execute('m', ?)", [s])
    con.close()


@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    _run(f"CREATE DATABASE {DB}",
         f"CREATE TABLE {DB}.orders (id INT PRIMARY KEY, amt DECIMAL(12,2), name VARCHAR(40), day DATE, at DATETIME, "
         "status ENUM('new','paid'), ok BOOLEAN, ratio DOUBLE, big BIGINT, note TEXT)",
         f"INSERT INTO {DB}.orders SELECT seq, seq * 1.25, CONCAT('é ', seq), '2024-01-01' + INTERVAL (seq % 400) DAY, "
         "'2024-01-01' + INTERVAL seq MINUTE, IF(seq % 2, 'new', 'paid'), seq % 3 = 0, seq / 7, seq * 1000000000, "
         "IF(seq % 5, CONCAT('n', seq), NULL) "
         "FROM (WITH RECURSIVE s AS (SELECT 1 AS seq UNION ALL SELECT seq + 1 FROM s WHERE seq < 1000) "
         "SELECT s.seq + 1000 * k.k AS seq FROM s, (SELECT 0 AS k UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 "
         "UNION SELECT 4) k) numbers")
    try:
        with pg2lake.connect(URL, schema=DB, kind="mysql", home=tmp_path_factory.mktemp("my")) as lake:
            lake.convert("orders", "all")
            lake.register("orders")
            yield lake
    finally:
        _run(f"DROP DATABASE {DB}")


def test_every_copy_matches(lake):
    res = lake.verify(engines=["duckdb", "clickhouse"])
    assert [r for r in res if not r["ok"]] == []
    assert len(res) == 8 + 5


@pytest.mark.parametrize("password", ["p@ss/w:rd?#", "sp ace", "quo'te", 'dq"x', "back\\slash", "a=b", "p%40", "é ñ"])
def test_any_password_connects(lake, tmp_path, password):
    user = f"u{os.getpid()}"
    literal = password.replace("\\", "\\\\").replace("'", "''")
    _run(f"DROP USER IF EXISTS {user}@'%'", f"CREATE USER {user}@'%' IDENTIFIED BY '{literal}'", f"GRANT SELECT ON {DB}.* TO {user}@'%'")
    parts = mysql._parse(URL)
    address = f"{parts['host']}:{parts['port']}/{DB}"
    try:
        for url, pw in ((f"mysql://{user}:{quote(password, safe='')}@{address}", None),
                        (f"mysql://{user}@{address}?ssl-mode=REQUIRED", password)):
            with pg2lake.connect(url, password=pw, kind="mysql", home=tmp_path) as other:
                assert other.settings.schema == DB and "orders" in other.tables()
    finally:
        _run(f"DROP USER {user}@'%'")


def test_tls_option_reaches_the_server():
    def cipher(mode):
        con = duckdb.connect()
        con.execute("LOAD mysql")
        con.execute(f"ATTACH '{mysql.build_dsn(f'{URL} ssl_mode={mode}')}' AS m (TYPE mysql, READ_ONLY)")
        return con.execute("SELECT * FROM mysql_query('m', ?)", ["SHOW STATUS LIKE 'Ssl_cipher'"]).fetchall()[0][1]

    assert cipher("required") and not cipher("disabled")


def test_unsigned_integers_keep_their_largest_values(lake, tmp_path):
    _run(f"CREATE TABLE {DB}.uns (id INT PRIMARY KEY, a TINYINT UNSIGNED, b SMALLINT UNSIGNED, c MEDIUMINT UNSIGNED, "
         "d INT UNSIGNED, e BIGINT UNSIGNED, f DECIMAL(65,30))",
         f"INSERT INTO {DB}.uns VALUES (1, 0, 0, 0, 0, 0, 0.5), (2, NULL, NULL, NULL, NULL, NULL, NULL), "
         "(3, 255, 65535, 16777215, 4294967295, 18446744073709551615, 1.5)")
    try:
        with pg2lake.connect(URL, schema=DB, kind="mysql", home=tmp_path) as other:
            other.convert("uns", "all")
            other.register("uns")
            res = other.verify("uns", engines=["duckdb", "clickhouse"])
            assert len(res) == 8 + 5 and [r for r in res if not r["ok"]] == []
            for target in ("iceberg", "delta", "orc", "avro"):
                row = other.sql("SELECT a, b, c, d, e FROM uns WHERE id = 3", target)[0]
                assert [int(v) for v in row.values()] == [255, 65535, 16777215, 4294967295, 18446744073709551615]
            notes = catalog.current(other.settings.warehouse, "uns", "parquet")[0].options["conversions"]
            assert notes["e"] == "unsigned bigint → decimal(20,0)" and "about 15 digits" in notes["f"]
    finally:
        _run(f"DROP TABLE {DB}.uns")


def test_values_duckdb_would_change_by_default(tmp_path):
    _run(f"CREATE TABLE {DB}.odd (id INT PRIMARY KEY, flag TINYINT(1), small TINYINT, ts TIMESTAMP NULL, d DATE)",
         f"INSERT IGNORE INTO {DB}.odd VALUES (1, 5, -128, FROM_UNIXTIME(1704110400), '0000-00-00'), (2, 0, 127, NULL, '2024-01-01')",
         "SET GLOBAL time_zone = '+05:30'")
    try:
        with pg2lake.connect(URL, schema=DB, kind="mysql", home=tmp_path) as other:
            other.convert("odd", "all")
            other.register("odd")
            res = other.verify("odd", engines=["duckdb", "clickhouse"])
            assert len(res) == 8 + 5 and [r for r in res if not r["ok"]] == []
            first, second = other.sql("SELECT * FROM odd ORDER BY id")
        assert (first["flag"], second["flag"], first["small"], second["small"]) == (5, 0, -128, 127)
        assert first["flag"] is not True                              # TINYINT(1) isn't only true and false
        assert first["ts"] == dt.datetime(2024, 1, 1, 12)             # UTC, whatever the server's time zone
        assert first["d"] is None and second["d"] == dt.date(2024, 1, 1)
    finally:
        _run("SET GLOBAL time_zone = 'SYSTEM'", f"DROP TABLE {DB}.odd")


def test_changed_source_row_is_found(lake):
    _run(f"UPDATE {DB}.orders SET note = 'x1' WHERE id = 1")      # same length as before
    res = lake.verify("orders")
    assert res and not any(r["ok"] for r in res)
    assert all("1 source rows are not in the copy" in r["detail"] for r in res)
