"""pg2lake query: SQL selection and the summary rows (no database needed)."""

import argparse

import pytest

from pg2lake.cli.query import _query_sql, query_rows
from pg2lake.query.compare import RunResult
from pg2lake.query.presets import PRESETS
from pg2lake.query.runner import TargetRun


def args(**kw):
    base = dict(sql=None, preset=None, file=None)
    base.update(kw)
    return argparse.Namespace(**base)


def test_sql_sources(tmp_path):
    assert _query_sql(args(sql="SELECT 1")) == "SELECT 1"
    f = tmp_path / "q.sql"
    f.write_text("SELECT 2")
    assert _query_sql(args(file=str(f))) == "SELECT 2"
    assert _query_sql(args(preset="TPC-H Q6")) == PRESETS["TPC-H Q6: one year of discounted sales"]["sql"]
    with pytest.raises(ValueError, match="exactly one"):
        _query_sql(args(sql="SELECT 1", preset="q6"))
    with pytest.raises(ValueError, match="matches 0 presets"):
        _query_sql(args(preset="no such preset"))


def test_query_rows_sorted_with_stats():
    pg = RunResult("Postgres", times=[0.100, 0.200, 0.300], cold=0.5)
    fast = RunResult("Parquet", times=[0.010, 0.020, 0.030], cold=0.05)
    broken = RunResult("Iceberg (Parquet)", error="boom")
    wrong = RunResult("Delta Lake (Parquet)", times=[1.0])
    rows = query_rows([
        TargetRun("postgres", pg),
        TargetRun("iceberg", broken, match=None, match_msg="boom"),
        TargetRun("parquet", fast, match=True),
        TargetRun("delta", wrong, match=False, match_msg="First difference: ..."),
    ])
    assert [r["target"] for r in rows] == ["Parquet", "Postgres", "Delta Lake (Parquet)", "Iceberg (Parquet)"]  # by median, errors last
    p = rows[0]
    assert (p["median_ms"], p["min_ms"], p["first_ms"], p["vs_postgres"]) == (20.0, 10.0, 50.0, 10.0)
    assert p["runs_ms"] == [10.0, 20.0, 30.0]
    assert rows[1]["match"] == "reference"
    assert rows[2]["match"] == "no" and rows[2]["error"].startswith("First difference")
    assert rows[3]["match"] == "error" and rows[3]["median_ms"] is None
