"""Replicating tables without a usable primary key, against a real Postgres (see test_cdc_postgres.py)."""

import random
import threading

import psycopg
import pytest

from pg2lake.cdc import CDCError, change_log, iceberg, state
from pg2lake.sources.postgres import replication as postgres
from test_cdc_postgres import TYPES, URL, src  # noqa: F401  (src is a fixture)

pytestmark = pytest.mark.skipif(not URL, reason="set PG2LAKE_TEST_CDC_PG to a disposable Postgres with wal_level=logical")

KEYLESS = "CREATE TABLE t (a int, v text, n numeric(12, 2))"
FILL = "INSERT INTO t SELECT i % 100, 'row ' || i % 10, NULLIF(i % 3, 0) FROM generate_series(1, 5000) i"      # many duplicates


def test_duplicates_nulls_and_every_operation(src):  # noqa: F811
    src.sql(KEYLESS, FILL, "INSERT INTO t SELECT NULL, NULL, NULL FROM generate_series(1, 5)")
    src.cdc.init(["t"])
    one = "ctid = (SELECT min(ctid) FROM t WHERE {})"
    steps = [
        ["DELETE FROM t WHERE " + one.format("a = 7")],                                 # one of several identical rows
        ["DELETE FROM t WHERE " + one.format("a IS NULL")],
        ["UPDATE t SET v = 'new' WHERE " + one.format("a = 8"), "UPDATE t SET v = NULL WHERE a = 9"],
        ["INSERT INTO t VALUES (1, 'x', 1), (1, 'x', 1), (1, 'x', 1)", "DELETE FROM t WHERE " + one.format("v = 'x'")],
        ["INSERT INTO t VALUES (2, 'gone', 1)", "DELETE FROM t WHERE v = 'gone'"],        # leaves nothing to write
        ["UPDATE t SET a = a WHERE a = 3"],
        ["TRUNCATE t", "INSERT INTO t VALUES (1, 'a', 1), (1, 'a', 1)"],
        ["DELETE FROM t"],
    ]
    for statements in steps:
        src.sql(*statements)
        src.check("t", engines="duckdb,clickhouse")


def test_random_changes(src):  # noqa: F811
    src.sql("CREATE TABLE t (a int, b text)", "INSERT INTO t SELECT i % 5, chr(97 + i % 3) FROM generate_series(1, 60) i")
    src.cdc.init(["t"])
    rng = random.Random(4)
    for _ in range(12):
        for _ in range(rng.randint(1, 15)):
            row = f"(SELECT ctid FROM t ORDER BY a, b, ctid OFFSET {rng.randint(0, 40)} LIMIT 1)"
            src.sql(rng.choice([
                f"INSERT INTO t VALUES ({rng.randint(0, 5)}, '{rng.choice('abc')}')", f"DELETE FROM t WHERE ctid = {row}",
                f"UPDATE t SET a = {rng.randint(0, 5)} WHERE ctid = {row}", f"UPDATE t SET b = NULL WHERE ctid = {row}"]))
        src.check("t")


def test_every_type_including_those_too_inexact_for_a_key(src):  # noqa: F811
    names = ", ".join(TYPES)
    rows = [[v[i] for _, v in TYPES.values()] for i in (0, 1)]
    marks = ", ".join(["%s"] * len(TYPES))
    columns = ", ".join(f"{name} {sql_type}" for name, (sql_type, _) in TYPES.items())
    src.sql("CREATE TYPE mood AS ENUM ('sad', 'ok')", f"CREATE TABLE t ({columns}, big text)",
            "ALTER TABLE t ALTER COLUMN big SET STORAGE EXTERNAL")
    cast = lambda row: [None if v == "NULL" else v for v in row]  # noqa: E731
    for row in rows * 2:
        src.con.execute(f"INSERT INTO t ({names}, big) VALUES ({marks}, repeat('x', 20000))", cast(row))
    src.cdc.init(["t"])
    src.sql("ALTER TABLE t REPLICA IDENTITY FULL")
    first = next(iter(TYPES))
    src.sql(f"UPDATE t SET {first} = NULL WHERE ctid = (SELECT min(ctid) FROM t)")      # the large value isn't sent again
    src.check("t")
    update = change_log.read(src.lake.settings, "t")[0]
    assert update.before["big"] == update.after["big"] == "x" * 20000 and update.changed_columns == [first]
    src.sql("DELETE FROM t WHERE ctid IN (SELECT ctid FROM t ORDER BY ctid LIMIT 2)")
    src.check("t")


def test_numbers_that_look_equal(src):  # noqa: F811
    src.sql("CREATE TABLE t (f float8 PRIMARY KEY, n numeric)",
            "INSERT INTO t VALUES (1.5, 0.1), (2.5, 0.10), (0.1, 5), ('NaN', 'NaN'), ('Infinity', 3)",
            "CREATE TABLE z (f float8, n numeric)", "INSERT INTO z VALUES (0.0, 0.1), ('-0.0', 0.10), (0.0, 0.1), (1, 0.10)")
    src.cdc.init(["t", "z"])                                                 # a float key: compared as whole rows too
    src.sql("DELETE FROM t WHERE f = 2.5", "UPDATE t SET n = 6 WHERE f = 'NaN'",
            "DELETE FROM z WHERE ctid = '(0,2)'", "UPDATE z SET f = 2 WHERE n::text = '0.1'")
    src.check("t", "z")


def test_the_log_has_the_old_row_from_postgres(src):  # noqa: F811
    src.sql(KEYLESS, "INSERT INTO t VALUES (1, 'x', 1), (1, 'x', 1), (2, 'y', NULL)")
    src.cdc.init(["t"])
    src.sql("UPDATE t SET v = 'z' WHERE ctid = '(0,1)'", "DELETE FROM t WHERE a = 2")
    src.cdc.run_once()
    settings = src.lake.settings
    delete, update = change_log.read(settings, "t")
    assert update.before == {"a": "1", "v": "x", "n": "1.00"} and update.after == {"a": "1", "v": "z", "n": "1.00"}
    assert update.key is None and update.changed_columns == ["v"]
    assert delete.before == {"a": "2", "v": "y", "n": None} and delete.after is None
    assert change_log.explain_message(update)["old"] == update.before
    assert change_log.read(settings, "t", key="z") == [update] and change_log.read(settings, "t", key="y") == [delete]


@pytest.mark.parametrize("before, code", [("DEFAULT", "d"), ("NOTHING", "n"), ("FULL", "f"), ('USING INDEX "my idx"', "i")])
def test_the_table_setting_is_put_back(src, before, code):  # noqa: F811
    src.sql("CREATE TABLE t (a int NOT NULL, v text)", 'CREATE UNIQUE INDEX "my idx" ON t (a)', "INSERT INTO t VALUES (1, 'x')",
            f"ALTER TABLE t REPLICA IDENTITY {before}")
    src.cdc.check(["t"])
    assert src.identity("t") == code                                         # checking changes nothing
    src.cdc.init(["t"])
    assert src.identity("t") == "f"
    src.sql("UPDATE t SET v = 'y'")
    src.check("t")
    src.cdc.drop()
    assert src.identity("t") == code


def test_a_failed_setup_puts_the_setting_back(src, monkeypatch):  # noqa: F811
    src.sql(KEYLESS, FILL)

    def crash(*_, **__):
        raise RuntimeError("crash")

    with monkeypatch.context() as m:
        m.setattr(iceberg, "write_snapshots", crash)
        with pytest.raises(RuntimeError, match="crash"):
            src.cdc.init(["t"])
    assert src.identity("t") == "d" and src.slots() == 0
    src.sql("UPDATE t SET v = 'still works' WHERE a = 1")


def test_a_busy_table_is_not_waited_for(src, monkeypatch):  # noqa: F811
    monkeypatch.setattr(postgres, "LOCK_WAIT_S", 1)
    src.sql(KEYLESS, FILL)
    with psycopg.connect(URL) as other:
        other.execute(f"SELECT count(*) FROM {src.schema}.t")                 # an open transaction
        with pytest.raises(ValueError, match="in use by a long transaction"):
            src.cdc.init(["t"])
    assert src.slots() == 0 and state.load(src.lake.settings.warehouse) is None


def test_the_application_can_write_all_the_time(src):  # noqa: F811
    """Updates fail in Postgres if a published table can't identify rows, so setup and removal must never cause that."""
    src.sql(KEYLESS, FILL)
    errors, done = [], threading.Event()

    def write():
        with psycopg.connect(URL, autocommit=True) as conn:
            while not done.is_set():
                try:
                    conn.execute(f"UPDATE {src.schema}.t SET n = n + 1 WHERE a = 5")
                    conn.execute(f"DELETE FROM {src.schema}.t WHERE ctid = (SELECT min(ctid) FROM {src.schema}.t)")
                except Exception as e:
                    errors.append(e)

    writer = threading.Thread(target=write)
    writer.start()
    try:
        src.cdc.init(["t"])
        for _ in range(3):
            src.cdc.run_once()
        src.cdc.drop()
        src.cdc.init(["t"], replace=True)
    finally:
        done.set()
        writer.join()
    assert errors == []
    src.check("t")


@pytest.mark.parametrize("where", ["before the commit", "after the commit"])
def test_a_crash_never_repeats_a_change(src, monkeypatch, where):  # noqa: F811
    src.sql(KEYLESS, FILL)
    src.cdc.init(["t"])
    src.sql("INSERT INTO t VALUES (1, 'twin', 1), (1, 'twin', 1)", "DELETE FROM t WHERE ctid = (SELECT min(ctid) FROM t)")

    def crash(*_, **__):
        raise RuntimeError("crash")

    target = (iceberg, "_find_removed_rows") if where == "before the commit" else (postgres, "confirm")
    with monkeypatch.context() as m:
        m.setattr(*target, crash)
        with pytest.raises(RuntimeError, match="crash"):
            src.cdc.run_once()
    src.check("t")
    assert len(change_log.read(src.lake.settings, "t")) == 3


def test_a_copy_that_no_longer_matches_is_reported(src, monkeypatch):  # noqa: F811
    src.sql(KEYLESS, "INSERT INTO t VALUES (1, 'x', 1), (2, 'y', 2)")
    src.cdc.init(["t"])
    src.sql("DELETE FROM t WHERE a = 1")
    with monkeypatch.context() as m:
        m.setattr(iceberg, "_comparable", lambda expression, _: f"CAST({expression} AS VARCHAR) || random()")
        with pytest.raises(RuntimeError, match="not in the copy"):
            src.cdc.run_once()
    src.sql("ALTER TABLE t REPLICA IDENTITY DEFAULT")
    with pytest.raises(CDCError, match="no longer FULL"):
        src.cdc.run_once()
    src.sql("ALTER TABLE t REPLICA IDENTITY FULL")
    src.check("t")
