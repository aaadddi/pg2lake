"""A real MySQL / MariaDB through the public API: convert, register, verify. Skipped without one:

    docker run -d --rm --name pg2lake-test-mysql -e MARIADB_ROOT_PASSWORD=test -p 53306:3306 mariadb:11
    PG2LAKE_TEST_MYSQL="host=127.0.0.1 port=53306 user=root password=test" uv run pytest tests/test_mysql.py
"""

import os

import duckdb
import pytest

import pg2lake
from pg2lake import formats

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
         "IF(seq % 5, CONCAT('n', seq), NULL) FROM seq_1_to_5000")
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


def test_changed_source_row_is_found(lake):
    _run(f"UPDATE {DB}.orders SET note = 'x1' WHERE id = 1")      # same length as before
    res = lake.verify("orders")
    assert res and not any(r["ok"] for r in res)
    assert all("1 source rows are not in the copy" in r["detail"] for r in res)
