"""Saved results of verify: what is kept, what isn't, and which of them still say something about today's copies."""

import json
import sqlite3
import time

import pytest
from test_verify import _overwrite, lake  # noqa: F401  (lake is a fixture)

from pg2lake.cli.verify import cmd_checks
from pg2lake.copies import catalog, tableformats
from pg2lake.copies.export import export_table
from pg2lake.query import runner
from pg2lake.query.engines import DuckDBEngine
from pg2lake.verify import checks
from pg2lake.verify.rowcheck import DIFFERENT, FAILED, MATCHED, WAITING


def verify(s, table="t"):
    engines = {"duckdb": DuckDBEngine(s)}
    try:
        return runner.verify_all(s, engines, table, runner.all_keys(engines, table))
    finally:
        engines["duckdb"].close()


def test_a_check_is_saved_without_rows_of_the_table(lake):  # noqa: F811
    export_table(lake, "t")
    before = time.time()
    assert verify(lake)[0].ok
    _overwrite(lake, "* REPLACE (CASE WHEN id = 7 THEN 'nameXX' ELSE name END AS name)")
    result = verify(lake)[0]
    assert "nameXX" in result.detail and "nameXX" not in result.message
    wrong, good = checks.history(lake.warehouse, "t")
    assert (good.status, wrong.status) == (MATCHED, DIFFERENT) and good.id < wrong.id
    assert before <= good.checked_at <= wrong.checked_at and good.seconds > 0 and (good.matched, wrong.matched) == (1, 0)
    assert "1 source rows are not in the copy" in wrong.results[0]["message"]
    assert b"nameXX" not in (lake.warehouse / "pg2lake.db").read_bytes()


def test_a_new_copy_was_not_checked_yet(lake):  # noqa: F811
    export_table(lake, "t")
    tableformats.register(lake, "t", "iceberg")
    verify(lake)
    now = checks.newest(lake, "t", ["parquet", "iceberg", "clickhouse:parquet"])
    assert [now[k] and now[k].status for k in now] == [MATCHED, MATCHED, None]
    export_table(lake, "t")
    assert checks.newest(lake, "t", ["parquet", "iceberg"]) == {"parquet": None, "iceberg": None}   # registered again too
    verify(lake)
    tableformats.register(lake, "t", "iceberg")
    now = checks.newest(lake, "t", ["parquet", "iceberg"])
    assert now["parquet"] and now["iceberg"] is None


def test_the_newest_result_of_each_copy_counts(lake):  # noqa: F811
    result = lambda key, status: runner.VerifyResult(key, status, "why")  # noqa: E731
    checks.save(lake, "t", [result("iceberg", MATCHED), result("parquet", FAILED)], time.time())
    checks.save(lake, "t", [result("parquet", WAITING)], time.time())
    now = checks.newest(lake, "t", ["iceberg", "parquet"])
    assert (now["iceberg"].status, now["parquet"].status) == (MATCHED, WAITING)
    assert checks.worst([MATCHED, WAITING, FAILED, DIFFERENT]) == DIFFERENT


def test_old_checks_of_the_same_table_are_removed(lake, monkeypatch):  # noqa: F811
    monkeypatch.setattr(checks, "KEPT_PER_TABLE", 3)
    checks.save(lake, "other", [runner.VerifyResult("iceberg", MATCHED, "")], 1.0)
    for i in range(5):
        checks.save(lake, "t", [runner.VerifyResult("iceberg", MATCHED, str(i))], float(i))
    assert [c.results[0]["message"] for c in checks.history(lake.warehouse, "t")] == ["4", "3", "2"]
    assert len(checks.history(lake.warehouse)) == 4 and len(checks.history(lake.warehouse, limit=2)) == 2


def test_a_password_is_never_saved(tmp_path):
    from pg2lake.connection.config import make_settings

    s = make_settings("postgresql://me@h/db", "hunter2222", home=tmp_path)
    checks.save(s, "t", [runner.VerifyResult("iceberg", FAILED, "can't connect: password=hunter2222 host=h")], 1.0)
    assert b"hunter2222" not in (s.warehouse / "pg2lake.db").read_bytes()


def test_the_outcome_counts_even_if_it_cannot_be_saved(lake, monkeypatch):  # noqa: F811
    export_table(lake, "t")

    def locked(*args):
        raise sqlite3.OperationalError("database is locked")
    monkeypatch.setattr(checks, "save", locked)
    with pytest.warns(UserWarning, match="database is locked"):
        assert verify(lake)[0].ok


def test_looking_creates_nothing_and_the_command_lists(lake, monkeypatch, capsys):  # noqa: F811
    from types import SimpleNamespace

    monkeypatch.setattr("pg2lake.cli.common.make_settings", lambda **_: lake)
    args = SimpleNamespace(table=None, limit=20)
    cmd_checks(args)
    assert "No checks" in capsys.readouterr().out and not (lake.warehouse / "pg2lake.db").exists()
    checks.save(lake, "t", [runner.VerifyResult("iceberg", MATCHED, "fine", "0/1A", 5),
                            runner.VerifyResult("clickhouse:parquet", DIFFERENT, "2 rows differ", "0/1A", 5)], time.time())
    cmd_checks(args)
    out = capsys.readouterr().out
    assert "t: different, 1 of 2 copies identical at log position 0/1A" in out
    assert "2 rows differ" in out and "fine" not in out
    with sqlite3.connect(lake.warehouse / "pg2lake.db") as con:
        assert json.loads(con.execute("SELECT body FROM checks").fetchone()[0])["version"] == 5
    assert catalog.current(lake.warehouse) == []
