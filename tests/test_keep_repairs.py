"""Converting or registering again must not undo what the doctor repaired, nor lose a table that was registered (issue 26).

Every test that refreshes a copy also compares all its rows with the source."""

import json
import shutil
import sqlite3
from pathlib import Path

import pytest
from test_app_cdc import click, live
from test_app_history import open_page, text_of
from test_cdc_postgres import FILL, SIMPLE, src  # noqa: F401  (src is a fixture)
from test_checks import verify
from test_fingerprint import change_source
from test_verify import lake  # noqa: F401  (lake is a fixture)

from s3_server import URL as S3
from s3_server import s3_folder

from pg2lake import sources
from pg2lake.copies import catalog, formats, lakehouse, layout, tableformats
from pg2lake.copies.export import export_table
from pg2lake.doctor import health, maintenance
from pg2lake.verify.rowcheck import MATCHED

NAIVE = {"partition_by": "day", "transform": "month"}


def iceberg(s):
    """The Iceberg table as it is now."""
    return lakehouse.open_table(s, "t")


def look(s):
    """(score, partitions, sort order, data files) of the Iceberg table."""
    facts = health.gather(iceberg(s), name="t")
    return health.diagnose(facts).score, facts.partition_fields, facts.sort_keys, len(facts.data_files)


def repair(s):
    """Let the doctor do everything it recommends. Returns what `look` shows then."""
    facts = health.gather(iceberg(s), name="t")
    done = maintenance.apply(s, "t", maintenance.plan(facts, health.diagnose(facts), retention_s=0), retention_s=0)
    assert done.verified and done.before["score"] < done.after["score"], done
    return look(s)


def states(s):
    """The state of the Iceberg and the Delta table, such as ["ok", "stale"]."""
    return [tableformats.status(s, "t", f).state for f in ("iceberg", "delta")]


def all_rows_match(s, *targets):
    """Compare every row with the source. These copies must be there, and no others."""
    found = {r.key: r.status for r in verify(s)}
    assert found == dict.fromkeys(targets or ("parquet", "iceberg", "delta"), MATCHED), found


@pytest.fixture
def repaired(lake):  # noqa: F811
    """`t` with a partition per month, registered as both, and the Iceberg table repaired."""
    export_table(lake, "t", **NAIVE)
    for table_format in ("iceberg", "delta"):
        tableformats.register(lake, "t", table_format)
    naive = look(lake)
    assert repair(lake) != naive
    return lake


def test_converting_again_keeps_the_repair_and_both_tables(repaired):
    good = look(repaired)
    for n in (1, 2):                                # the second one has no repaired table to look at any more
        change_source(repaired, f"DELETE FROM s.t WHERE id = {n}")
        made = export_table(repaired, "t")
        assert made.rows == 1000 - n and made.registered == ["iceberg", "delta"] and not made.not_registered
        assert "keeps the repaired layout" in made.layout_note
        assert look(repaired) == good and states(repaired) == ["ok", "ok"]
        all_rows_match(repaired)


def test_a_repair_with_partitions_and_its_own_file_size_is_kept(lake):  # noqa: F811
    export_table(lake, "t", partition_by="day", transform="day")
    tableformats.register(lake, "t", "iceberg")
    rewrite = maintenance.Action("rewrite", "", "", {"target_file_size": 32 * 1024**2, "sort_by": "id",
                                                     "partition": {"column": "day", "from": "day", "to": "month"}})
    assert maintenance.apply(lake, "t", [rewrite]).verified
    export_table(lake, "t")
    saved = catalog.current(lake.warehouse, "t", "parquet")[0].options
    assert [saved[k] for k in ("partition_by", "transform", "sort_by", "target_file_size")] == ["day", "month", ["id"], "32MB"]
    assert look(lake)[1:3] == ([("day", "month")], ["id"])
    assert health.gather(iceberg(lake)).target_file_size == 32 * 1024**2
    all_rows_match(lake, "parquet", "iceberg")


def test_a_layout_the_user_chose_replaces_the_repair(repaired):
    made = export_table(repaired, "t", **NAIVE)
    assert "replaces the repaired layout" in made.layout_note and look(repaired)[1] == [("day", "month")]
    assert export_table(repaired, "t").layout_note == ""                  # the repair is gone, so the default is used
    assert look(repaired)[1:3] == ([], [])
    all_rows_match(repaired)


def test_only_a_file_size_leaves_the_rest_of_the_repair(repaired):
    good = look(repaired)
    export_table(repaired, "t", target_file_size="64MB")
    assert look(repaired)[1:3] == good[1:3] and health.gather(iceberg(repaired)).target_file_size == 64 * 1024**2
    all_rows_match(repaired)


def test_none_asks_for_no_partitions(repaired):
    export_table(repaired, "t", partition_by=layout.NONE)
    options = catalog.current(repaired.warehouse, "t", "parquet")[0].options
    assert options["partition_by"] is None and options["sort_by"] is None and layout.REPAIRED not in options
    all_rows_match(repaired)


def test_a_column_that_is_gone_does_not_stop_the_conversion(repaired):
    change_source(repaired, "ALTER TABLE s.t DROP COLUMN day")
    made = export_table(repaired, "t")
    assert "has no column day any more" in made.layout_note and made.registered == ["iceberg", "delta"]
    all_rows_match(repaired)


def test_a_partition_column_of_another_type_does_not_stop_the_conversion(lake):  # noqa: F811
    export_table(lake, "t", partition_by="day", transform="day")
    tableformats.register(lake, "t", "iceberg")
    rewrite = maintenance.Action("rewrite", "", "", {"target_file_size": 32 * 1024**2,
                                                     "partition": {"column": "day", "from": "day", "to": "month"}})
    assert maintenance.apply(lake, "t", [rewrite]).verified
    change_source(lake, "ALTER TABLE s.t ALTER day TYPE VARCHAR")
    assert "day is VARCHAR now, which has no month" in export_table(lake, "t").layout_note
    all_rows_match(lake, "parquet", "iceberg")


def test_a_source_column_named_like_the_helper_column_is_not_lost(lake):  # noqa: F811
    export_table(lake, "t", partition_by="day", transform="day")
    for table_format in ("iceberg", "delta"):
        tableformats.register(lake, "t", table_format)
    rewrite = maintenance.Action("rewrite", "", "", {"target_file_size": 32 * 1024**2,
                                                     "partition": {"column": "day", "from": "day", "to": "month"}})
    assert maintenance.apply(lake, "t", [rewrite]).verified
    change_source(lake, "ALTER TABLE s.t ADD COLUMN __PG2LAKE_part INTEGER DEFAULT 7")
    assert "the source has a column __pg2lake_part" in export_table(lake, "t").layout_note
    con = lakehouse.connect_all(lake)[0]
    for copy in ("parquet", "iceberg", "delta"):
        assert con.sql(f'SELECT DISTINCT __pg2lake_part FROM {copy}."t"').fetchall() == [(7,)], copy
    con.close()
    all_rows_match(lake)


def test_choosing_the_repaired_layout_yourself_is_a_choice(repaired):
    made = export_table(repaired, "t", sort_by=look(repaired)[2])
    assert made.layout_note == "" and layout.REPAIRED not in catalog.current(repaired.warehouse, "t", "parquet")[0].options
    all_rows_match(repaired)


def test_what_is_typed_as_sorting():
    assert layout.sort_columns("none", ["id"]) == [layout.NONE]
    assert layout.sort_columns("id, other", ["id"]) == ["id"] and layout.sort_columns("", ["id"]) is None


def test_a_table_with_many_commits_is_still_known(repaired):
    with iceberg(repaired).transaction() as tx:
        tx.set_properties({"write.metadata.previous-versions-max": "1"})
    for n in range(3):
        with iceberg(repaired).transaction() as tx:
            tx.set_properties({"n": str(n)})
    assert tableformats.register(repaired, "t", "iceberg").kept
    all_rows_match(repaired)


def test_a_registration_that_left_no_table_is_tried_again(repaired, monkeypatch):
    from pyiceberg.table import Table

    def fail(*_, **__):
        """As a disk that is full."""
        raise OSError("no room")

    with monkeypatch.context() as m:
        m.setattr(Table, "add_files", fail)                                # after the old table was dropped
        assert export_table(repaired, "t").not_registered == {"iceberg": "no room"}
        assert states(repaired)[0] == "not registered"
        assert "iceberg" in export_table(repaired, "t").not_registered     # again, and it still says so
    assert export_table(repaired, "t").registered == ["iceberg", "delta"]
    all_rows_match(repaired)
    lakehouse.drop_table(repaired, "t")                                    # removed on purpose: it stays away
    assert export_table(repaired, "t").registered == ["delta"]


def test_unreadable_metadata_does_not_stop_the_conversion(repaired):
    Path(iceberg(repaired).metadata_location.removeprefix("file://")).write_text("{}")
    assert tableformats.repaired_table(repaired, "t") is None
    made = export_table(repaired, "t")
    assert made.rows == 1000 and made.registered == ["delta"] and "can't be read" in made.not_registered["iceberg"]
    all_rows_match(repaired, "parquet", "delta")


def test_a_table_of_replication_is_never_replaced_by_a_conversion(repaired, monkeypatch):
    with iceberg(repaired).transaction() as tx:
        tx.set_properties({lakehouse.CDC_SOURCE: "postgres"})              # as `cdc drop` leaves it
    place = iceberg(repaired).metadata_location
    assert export_table(repaired, "t").registered == ["delta"]
    # Even if the table couldn't be read for a moment when the conversion began.
    monkeypatch.setattr(tableformats, "registered", lambda *_: ["iceberg"])
    assert "made by replication" in export_table(repaired, "t").not_registered["iceberg"]
    assert iceberg(repaired).metadata_location == place


def test_registering_again_keeps_an_up_to_date_repair(repaired):
    good, place = look(repaired), iceberg(repaired).metadata_location
    kept = tableformats.register(repaired, "t", "iceberg")
    assert kept.kept and kept.data_files == good[3] and kept.location == place == iceberg(repaired).metadata_location
    all_rows_match(repaired)
    back = tableformats.register(repaired, "t", "iceberg", replace=True)
    assert not back.kept and look(repaired)[1] == [("day", "month")]
    assert export_table(repaired, "t").layout_note == ""                  # going back also gives up the layout
    all_rows_match(repaired)


def test_a_damaged_repair_is_not_kept(repaired):
    shutil.rmtree(maintenance._data_dir(iceberg(repaired)))
    assert not tableformats.register(repaired, "t", "iceberg").kept
    all_rows_match(repaired)


@pytest.mark.parametrize("noticed_by", ["size", "time of each file", "time of the conversion"])
def test_a_repair_older_than_the_parquet_files_is_not_kept(repaired, monkeypatch, noticed_by):
    def fail(*_, **__):
        """As if pg2lake was stopped at this point."""
        raise KeyboardInterrupt

    if noticed_by == "time of the conversion":                             # recorded by an older version of pg2lake
        with sqlite3.connect(repaired.warehouse / "pg2lake.db") as con:
            con.execute("UPDATE conversions SET options = json_remove(options, '$.written')")
        assert tableformats.register(repaired, "t", "iceberg").kept
    change_source(repaired, "DELETE FROM s.t WHERE id < 500")
    with monkeypatch.context() as m, pytest.raises(KeyboardInterrupt):
        m.setattr(catalog, "record", fail)                                 # the files are replaced, but nobody noted it
        export_table(repaired, "t")
    if noticed_by != "size":                                               # as if the new files were just as big
        sizes = formats.measure("parquet", repaired.out_dir / "parquet" / "t")["file_sizes"]
        with sqlite3.connect(repaired.warehouse / "pg2lake.db") as con:
            con.execute("UPDATE conversions SET file_sizes = ?", (json.dumps(sizes),))
    good = look(repaired)
    with pytest.raises(ValueError, match="was interrupted"):
        tableformats.register(repaired, "t", "iceberg")
    assert look(repaired) == good
    assert export_table(repaired, "t").registered == ["iceberg", "delta"] and look(repaired)[1:3] == good[1:3]
    all_rows_match(repaired)


def test_the_source_going_away_changes_nothing(repaired, monkeypatch):
    def fail(*_):
        """As a source that can't be reached any more."""
        raise OSError("connection lost")

    with monkeypatch.context() as m, pytest.raises(OSError):
        m.setattr(sources, "table_stats", fail)
        export_table(repaired, "t")
    assert states(repaired) == ["ok", "ok"] and tableformats.register(repaired, "t", "iceberg").kept
    all_rows_match(repaired)


def test_the_copy_stays_if_registering_again_fails(repaired, monkeypatch):
    def fail(*_, **__):
        """As a disk that is full."""
        raise OSError("no room")

    with monkeypatch.context() as m:
        m.setattr(lakehouse, "register_table", fail)
        made = export_table(repaired, "t")
    assert made.not_registered == {"iceberg": "no room"} and made.registered == ["delta"] and states(repaired) == ["stale", "ok"]
    assert export_table(repaired, "t").registered == ["iceberg", "delta"] and states(repaired) == ["ok", "ok"]
    all_rows_match(repaired)


def test_nothing_is_registered_that_was_not_before(lake):  # noqa: F811
    assert export_table(lake, "t").registered == export_table(lake, "t").registered == []
    tableformats.register(lake, "t", "delta")
    assert export_table(lake, "t").registered == ["delta"] and states(lake) == ["not registered", "ok"]
    all_rows_match(lake, "parquet", "delta")


@pytest.mark.skipif(not S3, reason="set PG2LAKE_TEST_S3 to a disposable S3 server")
def test_a_copy_that_moves_to_s3_leaves_the_tables_alone(repaired, monkeypatch):
    good = look(repaired)
    made = export_table(repaired, "t", folder=s3_folder(monkeypatch))
    assert made.left_as_is == ["iceberg", "delta"] and made.registered == [] and not made.not_registered
    assert "keeps the repaired layout" in made.layout_note and look(repaired) == good
    assert states(repaired)[0] == "stale"
    all_rows_match(repaired, "parquet")


@live
def test_a_replicated_table_is_left_alone(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.lake.convert("t")
    src.lake.register("t", "iceberg")
    src.cdc.init(["t"], replace=True)
    before = src.lake.cdc().status()
    made = src.lake.convert("t")[0]
    assert made["registered"] == [] and made["not_registered"] == {} and made["layout_note"] == ""
    assert src.lake.cdc().status()["tables"] == before["tables"]
    src.check("t")


@live
def test_command_line_and_interface(src, capsys, monkeypatch):  # noqa: F811
    from pg2lake.cli.main import main
    from pg2lake.connection.config import to_environment

    src.sql(SIMPLE, FILL)
    s = src.lake.settings
    for name, value in to_environment(s).items():
        monkeypatch.setenv(name, value)
    main(["sync", "t", "--as", "all", "--target-file-size", "20KB"])
    rewrite = maintenance.Action("rewrite", "", "", {"target_file_size": 256 * 1024**2, "sort_by": "id"})
    assert maintenance.apply(s, "t", [rewrite]).verified
    capsys.readouterr()

    main(["register", "t"])
    assert "kept t in Iceberg" in capsys.readouterr().out
    at = open_page(s, "convert")
    assert "The doctor repaired the Iceberg table" in text_of(at) and "keeps the repaired layout" in text_of(at)
    with monkeypatch.context() as m:               # a table deleted after the page was opened must not take the form away
        def gone(*_):
            raise ValueError("Table t not found")
        m.setattr(sources, "columns", gone)
        at.run()
        assert not at.exception and "t: Table t not found" in [e.value for e in at.error]
        assert "convert_start" in [b.key for b in at.button]
    at.run()
    click(at, "Go back to the Parquet files")
    assert not tableformats.repaired_table(s, "t")

    assert maintenance.apply(s, "t", [rewrite]).verified
    main(["sync", "t"])                            # Iceberg only, but Delta must come back too
    out = capsys.readouterr().out
    assert "keeps the repaired layout: no partitions, sorted by id" in out and "Iceberg and Delta Lake again" in out
    assert states(s) == ["ok", "ok"] and look(s)[2] == ["id"]
    # Ends with an error if a row differs. Not with Spark: where it runs, it can't see the folder of this test.
    main(["verify", "t", "--engines", "duckdb"])
