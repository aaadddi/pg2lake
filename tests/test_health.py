"""Health checks against fixtures with known answers.

Unit tests feed hand-made TableFacts to diagnose(); integration tests build real
Iceberg tables with PyIceberg in a temp dir and cross-check the metadata the
health score reads against the Parquet footers, read independently with DuckDB.
"""

import random

import duckdb
import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.transforms import IdentityTransform

from pg2lake.maintenance import health
from pg2lake.maintenance.health import MB, DataFile, DeleteFile, TableFacts, diagnose, overlap

DAY_MS = 86400_000
NOW = 100 * DAY_MS


def facts(files, **kw) -> TableFacts:
    base = dict(table="t", data_files=files, delete_files=[], snapshots=[(1, NOW)], current_snapshot_id=1,
                manifests=[(0, 10_000)], partition_fields=[], sort_keys=[])
    base.update(kw)
    return TableFacts(**base)


def df(size, part=(), records=1000, **bounds) -> DataFile:
    return DataFile(path="x", partition=part, size=size, records=records, bounds=bounds)


def check(report, key):
    return next(c for c in report.checks if c.key == key)


# ---------------------------------------------------------------- overlap

def test_overlap_disjoint_is_zero():
    assert overlap([(0, 9), (10, 19), (20, 29)]) == {"files": 3, "depth": 1.0, "fraction": 0.0}


def test_overlap_touching_endpoints_do_not_count():
    # A sorted export can split one value across neighbouring files.
    assert overlap([(0, 10), (10, 20), (20, 30)])["fraction"] == 0.0


def test_overlap_identical_ranges_is_one():
    m = overlap([(0, 100)] * 5)
    assert m["fraction"] == 1.0 and m["depth"] == 5.0


def test_overlap_known_mixture():
    # [0,100] overlaps both others; [10,20] and [30,40] overlap only the big one -> counts 2,1,1
    m = overlap([(0, 100), (10, 20), (30, 40)])
    assert m["depth"] == pytest.approx(1 + 4 / 3)
    assert m["fraction"] == pytest.approx((4 / 3) / 2)


def test_overlap_single_value_files():
    # Point inside a range overlaps it; equal points and a point on an endpoint don't.
    assert overlap([(5, 5), (0, 10)])["fraction"] == 1.0
    assert overlap([(5, 5), (5, 5)])["fraction"] == 0.0
    assert overlap([(0, 0), (0, 10)])["fraction"] == 0.0


def test_overlap_matches_brute_force():
    rng = random.Random(7)
    for _ in range(200):
        ranges = []
        for _ in range(rng.randint(2, 12)):
            a, b = rng.randint(0, 20), rng.randint(0, 20)
            ranges.append((min(a, b), max(a, b)))
        brute = sum(
            sum(1 for j, (lj, hj) in enumerate(ranges) if j != i and lj < hi and hj > lo)
            for i, (lo, hi) in enumerate(ranges)
        ) / len(ranges)
        assert overlap(ranges)["depth"] == pytest.approx(1 + brute)


# ---------------------------------------------------------------- scoring

def test_healthy_table_scores_100():
    files = [df(200 * MB, part=(("y", y),), k=(y * 10, y * 10 + 9)) for y in range(5)]
    r = diagnose(facts(files, partition_fields=[("k", "year")]), now_ms=NOW)
    assert r.score == 100 and r.recommendations == []


def test_many_tiny_files_in_one_partition():
    files = [df(1 * MB) for _ in range(20)]  # 20 MB total -> 1 file would do
    c = check(diagnose(facts(files), now_ms=NOW), "small_files")
    assert c.details["mergeable_files"] == 19
    assert c.penalty == c.weight and c.status == "bad"


def test_big_files_are_not_mergeable_waste():
    files = [df(100 * MB) for _ in range(3)]  # could be 2 files at 256 MB, but none are small
    assert check(diagnose(facts(files), now_ms=NOW), "small_files").details["mergeable_files"] == 0


def test_lone_small_file_per_partition_is_a_partitioning_problem():
    # 24 monthly partitions of 1 MB: compaction can't help, the transform is too fine.
    files = [df(1 * MB, part=(("m", m),)) for m in range(24)]
    r = diagnose(facts(files, partition_fields=[("d", "month")]), now_ms=NOW)
    sf = check(r, "small_files")
    assert sf.details["mergeable_files"] == 0                      # compaction alone removes nothing...
    assert sf.details["excess_files"] == 23 and sf.details["excess_from_partitioning"] == 23
    assert sf.status == "bad" and "Repartition" in sf.recommendation   # ...but the files are still waste
    assert r.score <= 65                                             # used to score 90
    p = check(r, "partitions")
    assert p.details["tiny_share"] == 1.0 and p.status == "bad"
    assert "month(d) → year" in p.recommendation


def test_tiny_partitions_and_mergeable_files_together():
    # 12 monthly partitions, each split into 4 small files: compaction removes 36, repartitioning 11 more.
    files = [df(1 * MB, part=(("m", m),)) for m in range(12) for _ in range(4)]
    sf = check(diagnose(facts(files, partition_fields=[("d", "month")]), now_ms=NOW), "small_files")
    assert sf.details["mergeable_files"] == 36 and sf.details["excess_files"] == 47
    assert "removes ~36" in sf.recommendation and "~11 more" in sf.recommendation


def test_healthy_partitioned_table_is_not_penalised():
    # Yearly partitions of ~21 MB (like lineitem at SF 1): no file is small, nothing is excess.
    files = [df(21 * MB, part=(("y", y),), k=(y * 10, y * 10 + 9)) for y in range(7)]
    r = diagnose(facts(files, partition_fields=[("k", "year")]), now_ms=NOW)
    assert check(r, "small_files").details["excess_files"] == 0 and r.score == 100


def test_deletes():
    files = [df(100 * MB, records=1000) for _ in range(4)]
    dels = [DeleteFile("d", 1, 1000, 50), DeleteFile("d", 2, 1000, 0)]
    c = check(diagnose(facts(files, delete_files=dels), now_ms=NOW), "deletes")
    assert c.details["delete_records"] == 50
    # record ratio 50/4000 = 1.25% -> 0.125; file ratio 2/4 = 0.5 -> worst of the two
    assert c.penalty == pytest.approx(c.weight * 0.5)


def test_snapshot_expiry_respects_retention_and_current():
    snaps = [(i, NOW - (30 - i) * DAY_MS) for i in range(30)]  # one per day, newest = current
    c = check(diagnose(facts([df(MB)], snapshots=snaps, current_snapshot_id=29), now_ms=NOW), "snapshots")
    # older than 5 days: ages 30..6 -> ids 0..24 = 25 snapshots
    assert c.details["expirable"] == 25 and c.penalty == c.weight


def test_manifests_only_penalised_when_many():
    few = check(diagnose(facts([df(MB)], manifests=[(0, 5000)] * 10), now_ms=NOW), "manifests")
    many = check(diagnose(facts([df(MB)], manifests=[(0, 5000)] * 200), now_ms=NOW), "manifests")
    assert few.penalty == 0 and many.penalty == many.weight and many.details["ideal"] == 1


def test_sort_check_unjudged_without_key_does_not_count():
    files = [df(200 * MB, a=(0, 100), b=(i * 10, i * 10 + 9)) for i in range(4)]
    r = diagnose(facts(files), now_ms=NOW)
    s = check(r, "sort")
    assert s.weight == 0 and s.details["best_clustered"][0] == "b"
    assert r.score == 100
    # Naming the badly clustered column costs the full 20 of 100.
    assert diagnose(facts(files), sort_key="a", now_ms=NOW).score == 80


def test_parse_helpers():
    assert health.parse_size("16MB") == 16 * MB and health.parse_size("1.5 KB") == 1536
    assert health.parse_duration("5d") == 5 * 86400 and health.parse_duration("0") == 0


# ---------------------------------------------------------------- real Iceberg tables

@pytest.fixture
def catalog(tmp_path):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("ns")
    return cat


SCHEMA = pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("g", pa.string(), nullable=False)])


def _batch(ids, g="a"):
    return pa.table({"id": pa.array(ids, pa.int64()), "g": pa.array([g] * len(ids))}, schema=SCHEMA)


def _parquet_bounds(paths):
    """Per-file min/max of `id`, from Parquet footers via DuckDB (independent of PyIceberg)."""
    con = duckdb.connect()
    rows = con.execute(
        "SELECT file_name, min(stats_min_value::BIGINT), max(stats_max_value::BIGINT), sum(num_values) "
        "FROM parquet_metadata(?) WHERE path_in_schema = 'id' GROUP BY file_name",
        [[p.removeprefix("file://") for p in paths]],
    ).fetchall()
    return {f: (lo, hi, n) for f, lo, hi, n in rows}


def test_appends_make_small_files_snapshots_manifests(catalog):
    tbl = catalog.create_table("ns.appends", schema=SCHEMA)
    for i in range(12):
        tbl.append(_batch(list(range(i * 100, i * 100 + 100))))
    f = health.gather(catalog.load_table("ns.appends"))
    assert len(f.data_files) == 12 and f.total_records == 1200
    assert len(f.snapshots) == 12 and len(f.manifests) == 12

    r = diagnose(f, sort_key="id", retention_s=0)
    assert check(r, "small_files").details["mergeable_files"] == 11
    assert check(r, "snapshots").details["expirable"] == 11
    assert check(r, "sort").details["key_fraction"] == 0.0   # appended in id order

    # Cross-check the bounds the health score read against the Parquet footers.
    footer = _parquet_bounds([d.path for d in f.data_files])
    for d in f.data_files:
        lo, hi, n = footer[d.path.removeprefix("file://")]
        assert d.bounds["id"] == (lo, hi) and d.records == n


def test_shuffled_appends_overlap(catalog):
    tbl = catalog.create_table("ns.shuffled", schema=SCHEMA)
    ids = list(range(1000))
    random.Random(1).shuffle(ids)
    for i in range(10):
        tbl.append(_batch(ids[i * 100:(i + 1) * 100]))
    r = diagnose(health.gather(tbl), sort_key="id")
    assert check(r, "sort").details["key_fraction"] > 0.9


def test_partitioned_table(catalog):
    tbl = catalog.create_table("ns.parts", schema=SCHEMA)
    with tbl.update_spec() as spec:
        spec.add_field("g", IdentityTransform(), "g")
    tbl.append(pa.concat_tables([_batch([1, 2], "a"), _batch([3], "b"), _batch([4, 5, 6], "c")]))
    f = health.gather(tbl)
    assert f.partition_fields == [("g", "identity")]
    assert sorted(d.partition for d in f.data_files) == [(("g", "a"),), (("g", "b"),), (("g", "c"),)]
    assert check(diagnose(f), "partitions").details["partitions"] == 3


def test_empty_table(catalog):
    tbl = catalog.create_table("ns.empty", schema=SCHEMA)
    r = diagnose(health.gather(tbl))
    assert r.score == 100 and r.overview["data_files"] == 0
