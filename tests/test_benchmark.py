"""Benchmarks: run, save/load round trip, and every export (markdown, CSV, JSON).

No Postgres: the reference run is replaced by DuckDB on the source table (the known answer).
ClickHouse joins in when chdb is installed, so "not supported" pairs are covered too.
"""

import csv
import io
import json

import duckdb
import pytest

from pg2lake.query import benchmark, runner
from pg2lake.query.compare import run_lakehouse
from pg2lake.query.engines import DuckDBEngine

from lake_fixture import ROWS, SOURCE, build_lake

QUERIES = {
    "Count: all rows": "SELECT count(*) AS n FROM t",
    "Sum: prices by year": "SELECT year(day) AS y, sum(price) AS s FROM t GROUP BY 1 ORDER BY 1",
}


@pytest.fixture(scope="module")
def bench(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("bench")
    s, _ = build_lake(tmp / "out", tmp / "warehouse")
    src = duckdb.connect()
    src.execute(SOURCE)

    def fake_postgres(settings, sql, runs=3, warmup=False, **_):
        return run_lakehouse(src, sql, runs=runs, engine="Postgres", warmup=warmup)

    engines = {"duckdb": DuckDBEngine(s)}
    try:
        from pg2lake.query.engines import ClickHouseEngine

        engines["clickhouse"] = ClickHouseEngine(s)
    except ImportError:
        pass
    mp = pytest.MonkeyPatch()
    mp.setattr(runner, "run_postgres", fake_postgres)
    b = benchmark.run(s, engines, QUERIES, runs=2, label="test run")
    mp.undo()
    return s, engines, b


def test_every_pair_runs_and_matches(bench):
    _, engines, b = bench
    keys = runner.all_keys(engines)
    for name in QUERIES:
        rows = {q["key"]: q for q in b.queries if q["query"] == name}
        assert rows["postgres"]["match"] == "reference"
        for k in keys:
            assert rows[k]["match"] == "yes", (name, k, rows[k]["error"])
            assert len(rows[k]["runs_ms"]) == 2 and rows[k]["median_ms"] > 0
    assert b.mismatches == []
    if "clickhouse" in engines:
        ns = {q["key"] for q in b.queries if q["match"] == "not supported"}
        assert ns == {"clickhouse:lance", "clickhouse:vortex", "clickhouse:delta"}


def test_storage_rows(bench):
    _, _, b = bench
    by = {(r["table"], r["format"]): r for r in b.storage}
    assert {f for _, f in by} >= {"parquet", "orc", "avro", "vortex", "lance", "arrow", "iceberg", "delta"}
    parquet, ice, delta = by[("t", "parquet")], by[("t", "iceberg")], by[("t", "delta")]
    assert parquet["rows"] == ROWS and parquet["metadata_files"] == 0
    # Table formats reuse the Parquet files: same data, their own metadata on top.
    for tf in (ice, delta):
        assert tf["data_bytes"] == parquet["data_bytes"] and tf["data_files"] == parquet["data_files"]
        assert tf["metadata_files"] > 0 and tf["metadata_bytes"] > 0 and tf["kind"] == "table format"


def test_save_load_history(bench):
    s, _, b = bench
    first = benchmark.save(s.warehouse, b)
    loaded = benchmark.load(s.warehouse, first.id)
    assert loaded.queries == b.queries and loaded.storage == b.storage and loaded.sql == b.sql
    assert benchmark.load(s.warehouse).id == first.id                       # latest
    second = benchmark.save(s.warehouse, benchmark.Benchmark(**{**loaded.__dict__, "id": None, "label": "two"}))
    assert [h[0] for h in benchmark.history(s.warehouse)][:2] == [second.id, first.id]
    assert benchmark.load(s.warehouse, 10**6) is None


def test_csv_exports(bench):
    _, _, b = bench
    q = list(csv.DictReader(io.StringIO(benchmark.queries_csv(b))))
    assert list(q[0]) == benchmark.QUERY_FIELDS and len(q) == len(b.queries)
    timed = next(r for r in q if r["match"] == "yes")
    assert len(timed["runs_ms"].split()) == 2                              # runs space-separated
    st = list(csv.DictReader(io.StringIO(benchmark.storage_csv(b))))
    assert list(st[0]) == benchmark.STORAGE_FIELDS and len(st) == len(b.storage)


def test_markdown_report(bench):
    _, engines, b = bench
    md = benchmark.markdown(b)
    assert md.startswith("# pg2lake benchmark: test run")
    assert "Every result matched Postgres" in md and "### t (30,000 rows)" in md
    for name in QUERIES:
        assert f"### {name}" in md
    header, rows = benchmark.query_matrix(b, "Count: all rows")
    assert header == ["format", *(e.label for e in engines.values())]
    assert rows[-1][0] == "*Postgres*"
    assert sum("**" in c for r in rows for c in r) == 1                     # exactly one fastest cell
    if "clickhouse" in engines:
        assert "## Not supported" in md and "not supported" in " ".join(c for r in rows for c in r)


def test_mismatch_is_reported(bench):
    _, _, b = bench
    bad = benchmark.Benchmark(**{**b.__dict__, "queries": [dict(q) for q in b.queries]})
    victim = next(q for q in bad.queries if q["match"] == "yes")
    victim.update(match="no", error="First difference: row 1, column 'n': 30000 vs 30001.")
    assert bad.mismatches == [victim]
    md = benchmark.markdown(bad)
    assert "**Mismatches:**" in md and "30001" in md and "✗" in md


def test_export_files(bench, tmp_path):
    _, _, b = bench
    paths = benchmark.export(b, tmp_path / "out")
    assert sorted(paths) == ["benchmark.json", "queries.csv", "report.md", "storage.csv"]
    data = json.loads(paths["benchmark.json"].read_text())
    assert data["label"] == "test run" and len(data["queries"]) == len(b.queries)
