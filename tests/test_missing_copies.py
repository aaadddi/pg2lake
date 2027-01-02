"""A query on a format its table was never copied to must say so, not read another copy of the table."""

import sys

import duckdb
import pytest

from pg2lake.cli import common
from pg2lake.cli import main as cli
from pg2lake.copies import lakehouse, tableformats
from pg2lake.query import benchmark, runner
from pg2lake.query.compare import run_lakehouse
from pg2lake.query.engines import DuckDBEngine

from lake_fixture import SOURCE, build_lake

QUERY = "SELECT count(*) AS n FROM t"


@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    """t in every format and as Iceberg, but not as Delta; u has a Delta copy, so the delta target exists."""
    tmp = tmp_path_factory.mktemp("missing")
    s, _ = build_lake(tmp / "out", tmp / "warehouse")
    con, _ = lakehouse.connect_all(s)
    _only_as_delta(s, con)
    con.close()
    engines = {"duckdb": DuckDBEngine(s)}
    try:
        from pg2lake.query.engines import ClickHouseEngine

        engines["clickhouse"] = ClickHouseEngine(s)
    except ImportError:
        pass
    return s, engines


def _only_as_delta(settings, con):
    """Copy t to u (Parquet and Delta), then take t's Delta log away."""
    import shutil

    from pg2lake.copies import catalog, formats

    dest = formats.location(settings.out_dir, "parquet", "u")
    rows = formats.write(con, "SELECT * FROM iceberg.t", "parquet", dest, 1024**3)
    m = formats.measure("parquet", dest)
    catalog.record(settings.warehouse, catalog.Conversion(
        source_table="u", format="parquet", location=str(dest), options={}, rows=rows, data_files=m["data_files"],
        data_bytes=m["data_bytes"], file_sizes=m["file_sizes"], metadata_files=m["metadata_files"],
        metadata_bytes=m["metadata_bytes"], write_seconds=0.0))
    tableformats.register(settings, "u", "delta")
    shutil.rmtree(formats.location(settings.out_dir, "parquet", "t") / "_delta_log")


@pytest.fixture
def postgres(monkeypatch):
    """DuckDB on the source tables stands in for Postgres."""
    src = duckdb.connect()
    src.execute(SOURCE)
    src.execute("CREATE TABLE u AS FROM t")
    monkeypatch.setattr(runner, "run_postgres", lambda settings, sql, runs=3, warmup=False, **_: run_lakehouse(
        src, sql, runs=runs, engine="Postgres", warmup=warmup))


def test_duckdb_never_reads_another_copy(lake):
    _, engines = lake
    duck = engines["duckdb"]
    assert duck.targets["delta"] == ["u"] and "t" in duck.targets["iceberg"]
    assert "does not exist" in duck.run(QUERY, "delta", runs=1).error          # not Iceberg's 30,000 rows
    assert duck.run(QUERY, "iceberg", runs=1).rows == [(30_000,)]
    in_main = duck.con.execute("SELECT view_name FROM duckdb_views() WHERE schema_name = 'main' AND NOT internal").fetchall()
    assert not {"t", "u"} & {name for name, in in_main}                         # nothing to fall back to


def test_missing_copies_are_listed_and_not_run(lake, postgres):
    s, engines = lake
    keys = runner.all_keys(engines)
    by = {r.target: r for r in runner.run_all(s, engines, QUERY, keys, runs=1)}
    assert list(by)[-1] == "delta" and by["delta"].not_run == runner.NO_COPY
    assert by["delta"].match is None and not by["delta"].result.times and "t has no copy" in by["delta"].match_msg
    assert all(by[k].match for k in keys if k != "delta")
    assert runner.summary_rows(list(by.values()))[-1]["match"] == "no copy"
    # Only Parquet and Delta hold u, on every engine.
    assert set(runner.missing_copies(engines, "SELECT * FROM U", keys)) == {
        k for k in keys if runner.split_key(k)[1] not in ("parquet", "delta")}


def test_an_unusable_copy_gives_its_own_reason(lake, monkeypatch):
    _, engines = lake
    monkeypatch.setitem(engines["duckdb"].problems, "delta.t", "its files are gone")
    assert runner.missing_copies(engines, QUERY, ["delta"]) == {"delta": "its files are gone"}


def test_tables_in():
    assert runner.tables_in('WITH x AS (SELECT * FROM a) SELECT * FROM x JOIN "B" ON EXISTS (SELECT 1 FROM public.c)') == {
        "a", "B", "c"}
    assert runner.tables_in("SELECT 1") == runner.tables_in("SELEC") == set()


def test_benchmark_reports_no_copy(lake, postgres):
    s, engines = lake
    b = benchmark.run(s, {"duckdb": engines["duckdb"]}, {"Count": QUERY}, runs=1)
    assert b.mismatches == []
    assert ["Delta Lake (Parquet)", "no copy"] in benchmark.query_matrix(b, "Count")[1]
    assert "## No copy" in benchmark.markdown(b) and "t has no copy" in benchmark.markdown(b)


@pytest.mark.parametrize("extra, code", [([], 0), (["--targets", "parquet"], 0), (["--targets", "parquet,delta"], 1),
                                         (["--targets", "delta"], 1)])
def test_query_command_fails_if_a_named_target_has_no_copy(lake, postgres, monkeypatch, capsys, extra, code):
    s, _ = lake
    monkeypatch.setattr(common, "make_settings", lambda **_: s)
    monkeypatch.setattr(sys, "argv", ["pg2lake"])
    try:
        cli.main(["query", QUERY, "--engines", "duckdb", "--runs", "1", "--quiet", *extra])
        exited = 0
    except SystemExit as stop:
        exited = stop.code or 0
    assert exited == code, capsys.readouterr()
