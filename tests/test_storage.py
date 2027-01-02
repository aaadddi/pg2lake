"""Storage report: bytes and file counts match the disk, shared files are marked, totals are fair."""

import json
import shutil
from pathlib import Path

import pytest

from pg2lake.copies import catalog, disk_use, formats
from pg2lake.doctor import maintenance

from lake_fixture import build_lake


@pytest.fixture
def lake(tmp_path):
    return build_lake(tmp_path / "out", tmp_path / "warehouse")[0]


def test_report_matches_the_disk(lake):
    by = {r["format"]: r for r in disk_use.report(lake, "t")}
    assert set(by) == {*formats.FORMATS, "iceberg", "delta"}
    files = [Path(p) for p in formats.parquet_files(formats.location(lake.out_dir, "parquet", "t"))]
    assert by["parquet"]["total_files"] == len(files)
    assert by["parquet"]["total_bytes"] == sum(p.stat().st_size for p in files)
    assert by["parquet"]["data_files"] == 7                          # one per year
    for tf in ("iceberg", "delta"):
        assert by[tf]["shares_parquet_files"] and by[tf]["data_bytes"] == by["parquet"]["data_bytes"]
        assert by[tf]["metadata_files"] > 0
    assert not by["parquet"]["shares_parquet_files"]


def test_iceberg_after_a_rewrite_counts_its_own_files(lake):
    from pg2lake.copies.details import lakehouse
    from pg2lake.doctor import health

    tbl = lakehouse.get_catalog(lake).load_table((lake.namespace, "t"))
    f = health.gather(tbl, name="t")
    maintenance.apply(lake, "t", maintenance.plan(f, health.diagnose(f)))
    ice = next(r for r in disk_use.report(lake, "t") if r["format"] == "iceberg")
    own = list((lake.warehouse / "public" / "t" / "data").rglob("*.parquet"))
    assert not ice["shares_parquet_files"]
    assert ice["data_files"] == len(own) and ice["data_bytes"] == sum(p.stat().st_size for p in own)


def test_totals_leave_out_formats_missing_a_table(lake):
    one = catalog.current(lake.warehouse, "t", "parquet")[0]
    one.source_table, one.pg_total_bytes = "u", 10 * one.data_bytes   # a second table, without Iceberg and Delta
    one.location = str(formats.location(lake.out_dir, "parquet", "u"))
    shutil.copytree(formats.location(lake.out_dir, "parquet", "t"), one.location, ignore=shutil.ignore_patterns("_delta_log"))
    catalog.record(lake.warehouse, one)
    rows, missing = disk_use.totals(lake)
    assert [r["format"] for r in rows if r["format"] != "postgres"] == ["parquet"]
    assert rows[-1]["total_bytes"] == 2 * one.data_bytes
    assert missing["Iceberg (Parquet)"] == missing["Delta Lake (Parquet)"] == ["u"]


def test_cli(lake, monkeypatch, capsys):
    from pg2lake.cli import common
    from pg2lake.cli import main as cli

    monkeypatch.setattr(common, "make_settings", lambda **_: lake)
    cli.main(["storage", "t", "--format", "json"])
    assert {r["format"] for r in json.loads(capsys.readouterr().out)} >= {"parquet", "delta"}
    cli.main(["storage"])
    assert "* Uses the Parquet copy's data files" in capsys.readouterr().out
