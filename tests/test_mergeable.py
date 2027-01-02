"""Which small files a repair combines: hand-made tables with known answers, then what a real repair does with them."""

import datetime as dt
from collections import Counter

import pyarrow as pa
import pytest
from pyiceberg.transforms import DayTransform, HourTransform, IdentityTransform, MonthTransform, YearTransform

from pg2lake.connection.config import Settings
from pg2lake.copies import lakehouse
from pg2lake.maintenance import health, mergeable, repair
from pg2lake.maintenance.health import MB, DataFile, TableFacts, diagnose
from pg2lake.maintenance.mergeable import Mergeable

from lake_fixture import build_lake
from test_app_history import go_to, open_page

MONTHLY = {0: {"day_month": ("day", "month")}}


def file(path, size, **partition):
    """One data file; its partition is given as field name = Iceberg's value."""
    return DataFile(path, tuple(partition.items()), size, records=1000)


def facts_of(files, partition_fields=()):
    """The facts of a table with these files."""
    return TableFacts("t", files, [], [(1, 0)], 1, [(0, 10_000)], list(partition_fields), [])


def rewrite(target=256 * MB, **partition):
    """A plan that rewrites the table, perhaps with another partitioning."""
    return [repair.Action("rewrite", "", "", {"target_file_size": target, **({"partition": partition} if partition else {})})]


def test_only_small_files_with_others_in_their_partition():
    """Without new partitions: not a large file, and not a small one that stays alone."""
    files = [file("feb2", MB, day_month=637), file("big", 100 * MB, day_month=637), file("alone", MB, day_month=638),
             file("jan1", MB, day_month=636), file("jan2", MB, day_month=636)]
    found = mergeable.find(facts_of(files, [("day", "month")]), rewrite(), 16 * MB, MONTHLY)
    assert [(f.path, f.partition, f.merged_with) for f in found.files] == [
        ("jan1", "2023-01", "the other files of 2023-01"), ("jan2", "2023-01", "the other files of 2023-01"),
        ("feb2", "2023-02", "the other files of 2023-02")]


def test_a_small_file_next_to_a_full_one_is_left_out():
    """Two files are needed for these bytes anyway, so merging wouldn't save one."""
    files = [file("full", 256 * MB), file("rest", MB)]
    assert mergeable.find(facts_of(files), rewrite(), 16 * MB, {}) == Mergeable([])


def test_coarser_partitions_merge_across_the_old_ones():
    """Months become years: a month that is alone in its year stays alone. Oldest first, whatever the order in the table."""
    files = [file("2023-03", MB, day_month=638), file("2022-12", MB, day_month=635), file("2023-01", MB, day_month=636)]
    facts = facts_of(files, [("day", "month")])
    found = mergeable.find(facts, rewrite(column="day", to="year"), 16 * MB, MONTHLY)
    assert [(f.path, f.merged_with) for f in found.files] == [("2023-01", "the other files of 2023"), ("2023-03", "the other files of 2023")]
    found = mergeable.find(facts, rewrite(column="day", to=None), 16 * MB, MONTHLY)
    assert [(f.path, f.merged_with) for f in found.files] == [(m, "all other files") for m in ("2022-12", "2023-01", "2023-03")]


def test_nothing_is_listed_without_a_rewrite():
    """The list follows the plan: if that leaves the files alone, so does the list."""
    files = [file("a", MB), file("b", MB)]
    assert mergeable.find(facts_of(files), [], 16 * MB, {}) == Mergeable([])
    assert mergeable.find(facts_of(files), [repair.Action("expire", "", "", {"retention_s": 0})], 16 * MB, {}) == Mergeable([])


def test_files_without_a_date_come_last_or_follow_their_commits():
    """A partition without a value has no date. Without partitions, the order of the commits decides."""
    files = [file("none", MB, day_month=None), file("none2", MB, day_month=None), file("old", MB, day_month=-1), file("new", MB, day_month=1)]
    found = mergeable.find(facts_of(files, [("day", "month")]), rewrite(column="day", to=None), 16 * MB, MONTHLY)
    assert [(f.path, f.partition) for f in found.files] == [("old", "1969-12"), ("new", "1970-02"), ("none", "no value"), ("none2", "no value")]
    files = [file("a", MB), file("b", MB), file("c", MB)]
    found = mergeable.find(facts_of(files), rewrite(), 16 * MB, {}, {"a": (3, 30.0), "b": (1, None), "c": (2, 20.0)})
    assert [(f.path, f.added) for f in found.files] == [("b", None), ("c", 20.0), ("a", 30.0)]


@pytest.fixture
def table(tmp_path):
    """A function that makes the Iceberg table `t` of a new project: (transform, the times of its rows per commit)."""
    settings = Settings(dsn="", schema="public", home=tmp_path, out_dir=tmp_path / "out", warehouse=tmp_path / "warehouse",
                        namespace="public")
    settings.warehouse.mkdir()

    def make(transform, *commits):
        catalog = lakehouse.get_catalog(settings)
        catalog.create_namespace_if_not_exists("public")
        rows = [pa.table({"at": pa.array(times, pa.timestamp("us")), "n": pa.array(range(len(times)), pa.int64())}) for times in commits]
        tbl = catalog.create_table(("public", "t"), rows[0].schema)
        if transform:
            with tbl.update_spec() as spec:
                spec.add_field("at", transform, "part")
        for data in rows:
            tbl.append(data)
        return settings, tbl

    return make


@pytest.mark.parametrize("transform, expected", [
    (YearTransform(), ["1969", "2023", "no value"]), (MonthTransform(), ["1969-12", "2023-02", "no value"]),
    (DayTransform(), ["1969-12-31", "2023-02-05", "no value"]), (HourTransform(), ["1969-12-31 23:00", "2023-02-05 07:00", "no value"]),
    (IdentityTransform(), ["1969-12-31 23:05:00", "2023-02-05 07:00:00", "no value"])], ids=str)
def test_partitions_are_shown_as_dates(table, transform, expected):
    """What Iceberg stores for each kind of partition, also before 1970 and without a value."""
    times = [dt.datetime(2023, 2, 5, 7), None, dt.datetime(1969, 12, 31, 23, 5)]
    _, tbl = table(transform, times, times)
    files = mergeable.of_table(tbl, health.gather(tbl), rewrite(), 16 * MB).files
    assert [f.partition for f in files] == [label for label in expected for _ in range(2)]


def test_the_list_is_what_a_real_repair_merges(table):
    """Months become years. Per year: one file afterwards, with the rows of every file that was listed for it."""
    months = [dt.datetime(2021 + m // 12, m % 12 + 1, 3) for m in range(25)]          # 2023 has only January
    settings, tbl = table(MonthTransform(), [m for m in months for _ in range(100)])
    facts, actions = health.gather(tbl), rewrite(column="at", to="year")
    actions[0].params["partition"]["from"] = "month"
    listed = mergeable.of_table(tbl, facts, actions, 16 * MB).files
    assert [f.partition for f in listed] == [f"{m:%Y-%m}" for m in months[:24]]

    assert repair.apply(settings, "t", actions).verified
    after = {1970 + f["partition"]["at_year"]: f["record_count"]
             for f in lakehouse.open_table(settings, "t").inspect.files().to_pylist()}
    rows = Counter()
    for f in listed:
        rows[f.merged_with] += f.records
    assert rows == {f"the other files of {year}": after[year] for year in (2021, 2022)} and len(after) == 3


def test_without_partitions_the_order_is_when_files_were_added(table):
    """Replicated tables look like this: one or more files per commit, and no partitions."""
    _, tbl = table(None, *[[dt.datetime(2023, 1, 1)]] * 3)
    facts = health.gather(tbl)
    files = mergeable.of_table(tbl, facts, repair.plan(facts, diagnose(facts)), 16 * MB).files
    assert [f.added for f in files] == [s.timestamp_ms / 1000 for s in tbl.metadata.snapshots]
    assert {(f.partition, f.merged_with) for f in files} == {("", "all other files")}


def test_partitions_a_microsecond_apart_are_different_partitions(table):
    """Partitions by the exact value of a timestamp: one small file in each, so there is nothing to merge."""
    times = [dt.datetime(2023, 1, 1, microsecond=m) for m in (2, 1)]
    _, tbl = table(IdentityTransform(), times)
    assert mergeable.of_table(tbl, health.gather(tbl), rewrite(), 16 * MB) == Mergeable([])
    tbl.append(tbl.scan().to_arrow())
    files = mergeable.of_table(tbl, health.gather(tbl), rewrite(), 16 * MB).files
    assert [f.partition for f in files] == [f"2023-01-01 00:00:00.00000{m}" for m in (1, 1, 2, 2)]


def another_partitioning(tbl, transform, *times):
    """Change how the table is partitioned, and add one file per time."""
    with tbl.update_spec() as spec:
        for f in tbl.spec().fields:
            spec.remove_field(f.name)
        spec.add_field("at", transform, f"at_{transform}")
    for time in times:
        tbl.append(pa.table({"at": pa.array([time], pa.timestamp("us")), "n": pa.array([1], pa.int64())}))


def test_files_with_an_older_and_finer_partitioning(table):
    """Files keep the partitions they were written with. Months and years of the same column still meet in a year."""
    _, tbl = table(MonthTransform(), [dt.datetime(2022, 5, 1), dt.datetime(2023, 5, 1)])
    another_partitioning(tbl, YearTransform(), dt.datetime(2023, 7, 1))
    found = mergeable.of_table(tbl, health.gather(tbl), rewrite(), 16 * MB)
    assert [(f.partition, f.merged_with) for f in found.files] == [(p, "the other files of 2023") for p in ("2023", "2023-05")]
    assert found.unknown == 0


@pytest.mark.parametrize("before", [YearTransform(), None], ids=str)
def test_files_with_an_older_partitioning_that_does_not_say_enough(table, before):
    """A year, or no partition at all, doesn't say which month the rows go to. That isn't the same as having no value:
    the two files that really have none are merged, and the older ones are only counted."""
    _, tbl = table(before, [dt.datetime(2022, 5, 1)], [dt.datetime(2023, 5, 1)])
    another_partitioning(tbl, MonthTransform(), None, None)
    found = mergeable.of_table(tbl, health.gather(tbl), rewrite(), 16 * MB)
    assert [(f.partition, f.merged_with) for f in found.files] == [("no value", "the other files of no value")] * 2
    assert found.unknown == 2
    everything = mergeable.of_table(tbl, health.gather(tbl), rewrite(column="at", to=None), 16 * MB)
    assert len(everything.files) == 4 and everything.unknown == 0                  # without partitions, all of them meet


def test_the_page_names_the_files_until_they_are_merged(tmp_path):
    """One row per file with its year, oldest first. After the repair there is nothing left to merge."""
    settings = build_lake(tmp_path / "out", tmp_path / "warehouse")[0]
    at = open_page(settings, "maintenance")
    shown = next(d.value for d in at.dataframe if "merged with" in d.value)
    assert shown["partition"].tolist() == [str(year) for year in range(1992, 1999)]
    assert set(shown["merged with"]) == {"all other files"} and "added" not in shown
    tbl = lakehouse.open_table(settings, "t")
    assert {f"file://{p}" for p in shown["path"]} == set(tbl.inspect.files()["file_path"].to_pylist())
    assert [e.label for e in at.expander if "merged" in e.label] == ["Files that can be merged (7)"]

    facts = health.gather(tbl)
    repair.apply(settings, "t", repair.plan(facts, diagnose(facts)))
    go_to(at, "maintenance")
    assert not [e.label for e in at.expander if "merged" in e.label]
