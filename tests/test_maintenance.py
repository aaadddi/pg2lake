"""`pg2lake doctor --apply`: the plan, the rewrite, the proof, and the rollback.

The lake fixture writes 30,000 rows partitioned by year into tiny files and registers them as
Iceberg and Delta on the same Parquet files, which is the setup --apply must never damage.
"""

import duckdb
import pytest

from pg2lake.copies import lakehouse, tableformats
from pg2lake.doctor import health, maintenance
from pg2lake.doctor.health import MB, DataFile, TableFacts, diagnose

from lake_fixture import CHECK, build_lake


@pytest.fixture
def lake(tmp_path):
    return build_lake(tmp_path / "out", tmp_path / "warehouse")


def _iceberg(s):
    return lakehouse.get_catalog(s).load_table((s.namespace, "t"))


def _plan(s, **kw):
    tbl = _iceberg(s)
    facts = health.gather(tbl, name="t")
    return maintenance.plan(facts, diagnose(facts, **kw), **kw)


def _snapshot_files(folder):
    return {p: (p.stat().st_size, p.stat().st_mtime_ns) for p in folder.rglob("*") if p.is_file()}


def _check(metadata_location):
    con = duckdb.connect()
    con.execute("INSTALL iceberg; LOAD iceberg")
    con.execute(f"CREATE VIEW t AS SELECT * FROM iceberg_scan('{metadata_location.removeprefix('file://')}')")
    return con.execute(CHECK).fetchall()[0]


# ---- plan (pure)

def _facts(files, partition_fields=()):
    return TableFacts(table="x", data_files=files, delete_files=[], snapshots=[(1, 0)], current_snapshot_id=1,
                      manifests=[(0, 10_000)], partition_fields=list(partition_fields), sort_keys=[])


def _df(size, part):
    return DataFile(path="x", partition=part, size=size, records=1000, bounds={})


def test_healthy_table_plans_nothing():
    files = [_df(200 * MB, (y,)) for y in range(7)]
    f = _facts(files, [("day", "year")])
    assert maintenance.plan(f, diagnose(f), now_ms=1) == []


def test_tiny_monthly_partitions_plan_coarser_partitioning():
    files = [_df(MB // 2, (m,)) for m in range(84)]
    f = _facts(files, [("day", "month")])
    actions = maintenance.plan(f, diagnose(f), now_ms=1)
    assert [a.kind for a in actions] == ["rewrite", "expire", "remove_orphans"]
    part = actions[0].params["partition"]
    assert part["from"] == "month" and part["to"] is None      # 42 MB total: even yearly is tiny
    assert actions[0].params["sort_by"] == "day"


def test_choose_transform_stops_at_the_first_big_enough():
    # 84 months × 50 MB: yearly partitions hold ~600 MB, comfortably over 16 MB
    files = [_df(50 * MB, (m,)) for m in range(84)]
    assert maintenance._choose_transform(_facts(files, [("day", "month")]), 16 * MB) == ("year", "day")
    # days of 1 MB: a month holds ~30 MB, enough
    files = [_df(MB, (d,)) for d in range(365)]
    assert maintenance._choose_transform(_facts(files, [("day", "day")]), 16 * MB) == ("month", "day")


# ---- apply

def test_apply_fixes_the_table_and_keeps_the_data(lake):
    s, expected = lake
    parquet_dir = s.out_dir / "parquet" / "t"
    shared_before = _snapshot_files(parquet_dir)
    before_meta = _iceberg(s).metadata_location

    res = maintenance.apply(s, "t", _plan(s, retention_s=0), retention_s=0)

    assert res.verified and not res.rolled_back
    assert res.before["score"] < res.after["score"] == 100
    assert res.after["files"] < res.before["files"]
    # no sort order on the table: the rewrite clusters by the old partition column
    assert res.after["partitioning"] == "none" and res.after["sort_order"] == "day"
    tbl = _iceberg(s)
    assert tbl.metadata_location != before_meta
    assert _check(tbl.metadata_location) == expected
    # new files live in the table's own folder; the shared Parquet copy is byte-for-byte untouched
    assert all("/warehouse/" in p for p in tbl.inspect.files()["file_path"].to_pylist())
    assert _snapshot_files(parquet_dir) == shared_before
    # Delta, which reads that same Parquet copy, still works, and Iceberg is still "ok"
    assert tableformats.status(s, "t", "delta").state == "ok"
    assert tableformats.status(s, "t", "iceberg").state == "ok"
    # retention 0: only the new snapshot is left, and nothing unreferenced remains in its folder
    assert len(tbl.metadata.snapshots) == 1
    assert tableformats.iceberg_metadata(tbl)[2] == 0
    assert maintenance.history(s.warehouse, "t")[0].id == res.id


def test_apply_twice_is_a_no_op_for_data(lake):
    s, expected = lake
    maintenance.apply(s, "t", _plan(s, retention_s=0), retention_s=0)
    assert [a.kind for a in _plan(s, retention_s=0)] == []      # healthy now, one snapshot: nothing to do
    assert _check(_iceberg(s).metadata_location) == expected


def test_mismatch_rolls_everything_back(lake, monkeypatch):
    s, expected = lake
    tbl = _iceberg(s)
    old_meta, old_spec = tbl.metadata_location, str(tbl.spec())
    monkeypatch.setattr(maintenance, "compare", lambda a, b: (False, "forced mismatch"))

    res = maintenance.apply(s, "t", _plan(s, retention_s=0), retention_s=0)

    assert res.rolled_back and not res.verified and "forced mismatch" in res.verify_message
    assert [a["kind"] for a in res.actions] == ["rewrite"]       # stopped: no expiry after a failed rewrite
    tbl = _iceberg(s)
    assert tbl.metadata_location == old_meta and str(tbl.spec()) == old_spec
    assert not any(maintenance._data_dir(tbl).rglob("*.parquet"))  # the failed rewrite's files are gone
    assert _check(tbl.metadata_location) == expected


def test_going_back_to_the_parquet_copy_removes_rewritten_files(lake):
    s, expected = lake
    maintenance.apply(s, "t", _plan(s, retention_s=0), retention_s=0)
    data_dir = maintenance._data_dir(_iceberg(s))
    assert any(data_dir.rglob("*.parquet"))
    tableformats.register(s, "t", "iceberg", replace=True)      # back to the Parquet copy, metadata only
    assert not data_dir.exists()
    assert _check(_iceberg(s).metadata_location) == expected
