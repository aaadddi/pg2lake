"""Copies in the formats pg2lake no longer has are deleted, and nothing else is (issue 114)."""

import logging
import os
import sqlite3
from types import SimpleNamespace

import pytest

from pg2lake.connection.config import make_settings
from pg2lake.copies import catalog, dropped, formats, lakehouse
from pg2lake.query import benchmark, runner
from pg2lake.storage import s3

from lake_fixture import build_lake
from s3_server import s3_folder
from test_app_history import open_page

needs_rights = pytest.mark.skipif(os.name != "posix" or os.geteuid() == 0, reason="this user may read and write anywhere")
PG = os.environ.get("PG2LAKE_TEST_PG")
needs_pg = pytest.mark.skipif(not PG, reason="set PG2LAKE_TEST_PG to a disposable server")
needs_s3 = pytest.mark.skipif(not os.environ.get("PG2LAKE_TEST_S3"), reason="set PG2LAKE_TEST_S3 to a disposable S3 server")
# What earlier versions wrote for a table t: {format: {file: size}}.
OLD = {"orc": {"t/part-00000.orc": 30, "t/part-00001.orc": 20}, "avro": {"t/part-00000.avro": 40}, "vortex": {"t/part-00000-1a2b3c4d.vortex": 50},
       "arrow": {"t/part-00000.arrow": 60},
       "lance": {"t.lance/data/0a.lance": 70, "t.lance/_versions/1.manifest": 5, "t.lance/_transactions/0-1.txn": 3}}


def old_copy(s, fmt, folder=None, files=None):
    """Write such a copy and its record. In S3 if `folder` is there."""
    written = files or OLD[fmt]
    top = next(iter(written)).split("/")[0]
    inside = {name.split("/", 1)[1]: size for name, size in written.items()}
    data = [n for name, n in inside.items() if name.endswith(f".{fmt}")]
    options = {"folder": str(folder)} if folder else {}
    if folder and s3.is_s3(str(folder)):
        root, options["files"] = f"{folder}/{fmt}/{top}", inside
        local = s.home / "to-upload" / fmt
        write(local, inside)
        s3.upload(local, list(inside), root)
    else:
        root = (folder or s.out_dir) / fmt / top
        write(root, inside)
    return catalog.record(s.warehouse, catalog.Conversion(
        source_table="t", format=fmt, location=str(root), options=options, rows=1, data_files=len(data), data_bytes=sum(data),
        file_sizes=data, metadata_files=len(inside) - len(data), metadata_bytes=sum(inside.values()) - sum(data), write_seconds=0.0))


def write(root, files):
    """Files of these sizes."""
    for name, size in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_bytes(b"x" * size)


def left(folder):
    """The files in a folder."""
    return sorted(p.relative_to(folder).as_posix() for p in folder.rglob("*") if p.is_file())


def records(s):
    """The formats with a record of an old copy."""
    return {c.format for c in catalog.dropped(s.warehouse, list(formats.DROPPED))}


@pytest.fixture
def s(tmp_path):
    return make_settings(PG or "postgresql://u@localhost:1/db", home=tmp_path / "project")


def test_old_copies_go_and_the_others_stay(tmp_path):
    s, _ = build_lake(tmp_path / "out", tmp_path / "warehouse")
    def contents():
        """Every byte of the copies that must stay."""
        return {p: p.read_bytes() for folder in (s.out_dir, s.warehouse / "public") for p in folder.rglob("*") if p.is_file()}

    before = contents()
    for fmt in formats.DROPPED:
        old_copy(s, fmt)
    elsewhere = tmp_path / "my disk"
    old_copy(s, "orc", elsewhere)
    done = dropped.clean(s)
    assert (done.deleted, done.bytes, done.kept, done.problems) == (6, 328, [], [])
    assert "Deleted 6 old copies" in done.message()
    assert contents() == before and left(elsewhere) == []
    assert sorted(p.name for p in s.out_dir.iterdir()) == ["parquet"]              # no empty folders
    assert not records(s) and [c.format for c in catalog.latest(s.warehouse)] == ["parquet"]
    assert dropped.clean(s).message() == ""                                         # said once
    con, targets = lakehouse.connect_all(s)
    assert set(targets) == {"parquet", "iceberg", "delta"}
    con.close()


@pytest.mark.parametrize("fmt", list(OLD))
def test_a_copy_that_another_program_changed_stays(s, fmt):
    c = old_copy(s, fmt)
    root = s.out_dir / fmt / c.location.rpartition("/")[2]
    first = next(iter(OLD[fmt])).split("/", 1)[1]
    (root / first).write_bytes(b"another size")
    before = left(root)
    done = dropped.clean(s)
    assert done.deleted == 0 and done.kept == [str(root)] and str(root) in done.message()
    assert left(root) == before and not records(s)                                   # and it isn't asked about again


def test_files_that_traded_sizes_stay(s):
    c = old_copy(s, "orc")
    write(s.out_dir / "orc" / "t", {"part-00000.orc": 20, "part-00001.orc": 30})
    assert dropped.clean(s).kept == [c.location] and len(left(s.out_dir)) == 2


def test_only_names_pg2lake_gives_count(s):
    """Another program's file with the ending and size of one that is missing."""
    old_copy(s, "orc")
    root = s.out_dir / "orc" / "t"
    (root / "part-00000.orc").rename(root / "mine.orc")
    write(root, {"part-00002.orc": 20})
    assert dropped.clean(s).bytes == 20 and left(root) == ["mine.orc", "part-00002.orc"]


@needs_rights
def test_nothing_is_deleted_while_a_folder_cannot_be_read(s):
    old_copy(s, "lance")
    root = s.out_dir / "lance" / "t.lance"
    write(root, {"data/0a.lance": 71})
    (root / "data").chmod(0)
    try:
        assert "couldn't be deleted now" in dropped.clean(s).message() and records(s) == {"lance"}
    finally:
        (root / "data").chmod(0o700)
    assert len(left(root)) == 3
    assert dropped.clean(s).kept == [str(root)]


def test_a_lance_table_with_a_newer_version_stays(s):
    old_copy(s, "lance")
    root = s.out_dir / "lance" / "t.lance"
    write(root, {"_versions/2.manifest": 5})
    assert dropped.clean(s).kept == [str(root)] and len(left(root)) == 4


@pytest.mark.parametrize("size", [4, 6])
def test_a_lance_table_with_an_edited_version_stays(s, size):
    old_copy(s, "lance")
    root = s.out_dir / "lance" / "t.lance"
    write(root, {"_versions/1.manifest": size})
    assert dropped.clean(s).kept == [str(root)] and len(left(root)) == 3


def test_files_of_others_stay(s):
    old_copy(s, "orc")
    root = s.out_dir / "orc" / "t"
    (root / "notes.txt").write_text("mine")
    (root / "precious").mkdir()
    (root / "precious" / "x.orc").write_bytes(b"x" * 30)                             # pg2lake writes no folders
    (s.out_dir / "orc" / ".DS_Store").write_bytes(b"")
    done = dropped.clean(s)
    assert done.deleted == 1 and done.kept == [str(root)]
    assert left(root) == ["notes.txt", "precious/x.orc"]


def test_a_link_is_not_followed(s, tmp_path):
    old_copy(s, "avro")
    write(tmp_path / "other", {"part-00000.avro": 40})
    (s.out_dir / "avro" / "t" / "link").symlink_to(tmp_path / "other")
    assert dropped.clean(s).kept and left(tmp_path / "other") == ["part-00000.avro"]


@pytest.mark.parametrize("linked", ["data", "_versions"])
def test_a_lance_copy_with_a_linked_part_is_left_alone(s, tmp_path, linked):
    c = old_copy(s, "lance")
    part, other = s.out_dir / "lance" / "t.lance" / linked, tmp_path / "other"
    part.rename(other)
    part.symlink_to(other)
    before = left(s.out_dir), left(other)
    done = dropped.clean(s)
    assert done.deleted == 0 and done.kept == [c.location] and (left(s.out_dir), left(other)) == before


@pytest.mark.parametrize("linked", ["orc/t", "orc"])
def test_a_copy_replaced_by_a_link_is_left_alone(s, tmp_path, linked):
    c = old_copy(s, "orc")
    link = s.out_dir / linked
    link.rename(tmp_path / "other")
    link.symlink_to(tmp_path / "other")
    done = dropped.clean(s)
    assert done.deleted == 0 and done.kept == [c.location] and len(left(tmp_path / "other")) == 2 and link.is_symlink()


def test_an_interrupted_clean_up_goes_on(s):
    old_copy(s, "orc")
    (s.out_dir / "orc" / "t" / "part-00000.orc").unlink()
    assert dropped.clean(s).bytes == 20 and not (s.out_dir / "orc").exists()
    old_copy(s, "lance")
    for name in ("data/0a.lance", "_versions/1.manifest"):
        (s.out_dir / "lance" / "t.lance" / name).unlink()
    assert dropped.clean(s).bytes == 3 and not (s.out_dir / "lance").exists()
    old_copy(s, "avro")
    (s.out_dir / "avro" / "t" / "part-00000.avro").unlink()                           # all gone, but its record
    assert dropped.clean(s).message() == "" and not records(s)


@pytest.mark.parametrize("chosen", [True, False])
def test_a_disk_that_is_away_is_tried_again(s, tmp_path, chosen):
    """A folder chosen for the copy, or the project's own out/ (PG2LAKE_OUT)."""
    disk = tmp_path / "disk" if chosen else s.out_dir
    old_copy(s, "orc", disk if chosen else None)
    disk.rename(tmp_path / "unplugged")
    for _ in range(2):
        assert dropped.clean(s).message() == "" and records(s) == {"orc"}
        disk.mkdir(exist_ok=True)                                                    # where it is mounted can stay, empty
    disk.rmdir()
    (tmp_path / "unplugged").rename(disk)
    assert dropped.clean(s).deleted == 1 and left(disk) == [] and not records(s)


@pytest.mark.parametrize("folder, rights", [("orc/t", 0o500), ("orc", 0)])
def test_what_cannot_be_deleted_is_said_and_tried_again(s, folder, rights):
    old_copy(s, "orc")
    root = s.out_dir / folder
    root.chmod(rights)
    try:
        if os.access(root, os.W_OK):
            pytest.skip("this user may write anywhere")
        done = dropped.clean(s)
        assert "couldn't be deleted now" in done.message() and records(s) == {"orc"}
    finally:
        root.chmod(0o700)
    assert dropped.clean(s).deleted == 1


def test_a_catalog_that_cannot_be_written_stops_nothing(s, monkeypatch):
    old_copy(s, "orc")

    def locked(*_):
        raise sqlite3.OperationalError("attempt to write a readonly database")
    with monkeypatch.context() as m:
        m.setattr(catalog, "forget", locked)
        done = dropped.clean(s)
    assert done.deleted == 1 and "readonly" in done.message() and records(s) == {"orc"}
    assert dropped.clean(s).message() == "" and not records(s)


def test_the_format_folder_stays_if_the_records_are_not_known_to_be_gone(s, monkeypatch):
    old_copy(s, "orc")
    real, calls = catalog.dropped, []

    def locked(*_):
        raise sqlite3.OperationalError("database is locked")

    def first_only(*args):
        calls.append(1)
        return real(*args) if len(calls) == 1 else locked()
    with monkeypatch.context() as m:
        m.setattr(catalog, "forget", locked)
        m.setattr(catalog, "dropped", first_only)
        dropped.clean(s)
    assert len(calls) == 2 and (s.out_dir / "orc").is_dir() and records(s) == {"orc"}
    dropped.clean(s)
    assert not records(s) and not (s.out_dir / "orc").exists()


def test_a_catalog_that_cannot_be_read_stops_nothing(s):
    s.warehouse.mkdir(parents=True)
    (s.warehouse / "pg2lake.db").write_bytes(b"not a database" * 100)
    assert "not a database" in dropped.clean(s).message() and dropped.waiting_in_s3(s) == 0


@needs_pg
def test_it_happens_when_a_project_is_opened(s, caplog):
    import pg2lake

    old_copy(s, "orc")
    with caplog.at_level(logging.WARNING, "pg2lake"), pg2lake.connect(PG, home=s.home):
        pass
    assert "Deleted 1 old copy" in caplog.text and not records(s)


@needs_pg
def test_the_overview_says_it(s):
    old_copy(s, "orc")
    assert any("Deleted 1 old copy" in i.value for i in open_page(s, "").info) and not records(s)


def test_a_dropped_format_is_refused_with_a_reason(s):
    with pytest.raises(ValueError, match="no longer"):
        formats.parse_formats("parquet,orc")
    with pytest.raises(ValueError, match="parquet"):
        formats.parse_formats("csv")
    assert formats.parse_formats("all") == ["parquet"]


def test_results_saved_by_earlier_versions_keep_their_names():
    assert [runner.target_label(f) for f in formats.DROPPED] == list(formats.DROPPED.values())
    assert runner.target_label("clickhouse:orc") == "ORC · ClickHouse"
    rows = [dict(query="q", key=k, format=k, engine="DuckDB", match="yes", median_ms=1.0) for k in ("orc", "parquet")]
    assert [r[0] for r in benchmark.query_matrix(SimpleNamespace(queries=rows), "q")[1]] == ["Parquet", "ORC"]


# ---- in S3

@pytest.fixture
def folder(monkeypatch):
    """A new folder in S3."""
    return s3_folder(monkeypatch)


@needs_s3
def test_s3_is_cleaned_only_when_asked(s, folder):
    for fmt in formats.DROPPED:
        old_copy(s, fmt, folder)
    s3.upload(s.home / "to-upload" / "orc", ["part-00000.orc"], f"{folder}/orc/mine")       # the same names, in another place
    assert dropped.clean(s).message() == "" and dropped.waiting_in_s3(s) == 5
    assert len(s3.files(folder)) == 9
    done = dropped.clean_s3(s)
    assert (done.deleted, done.bytes, done.kept) == (5, 278, [])
    assert list(s3.files(folder)) == ["orc/mine/part-00000.orc"] and dropped.waiting_in_s3(s) == 0
    assert dropped.clean_s3(s).message() == ""
    assert "Deleted 5 old copies" in dropped.take_unseen(s).message() and dropped.take_unseen(s) is None   # for the interface, once


@needs_s3
def test_a_changed_copy_in_s3_stays(s, folder):
    c = old_copy(s, "orc", folder)
    write(s.home / "other", {"part-00000.orc": 31})
    s3.upload(s.home / "other", ["part-00000.orc"], c.location)
    assert dropped.clean_s3(s).kept == [c.location] and len(s3.files(c.location)) == 2 and dropped.waiting_in_s3(s) == 0


@needs_s3
def test_s3_that_refuses_stops_nothing_and_is_tried_again(s, folder, monkeypatch):
    old_copy(s, "orc", folder)
    with monkeypatch.context() as m:
        m.setenv("AWS_SECRET_ACCESS_KEY", "wrong-secret")
        done = dropped.clean_s3(s)
        assert done.problems and done.deleted == 0 and dropped.waiting_in_s3(s) == 1
        assert "wrong-secret" not in done.message()
    assert dropped.clean_s3(s).deleted == 1


@needs_pg
@needs_s3
def test_the_storage_page_deletes_them_now(s, folder):
    old_copy(s, "orc", folder)
    at = open_page(s, "storage")
    assert any("1 old copy in S3" in c.value for c in at.caption) and dropped.waiting_in_s3(s) == 1
    next(b for b in at.button if b.key == "old_in_s3_delete").click().run()
    assert not at.exception and not at.error and any("Deleted 1 old copy" in i.value for i in at.info)
    assert dropped.waiting_in_s3(s) == 0 and s3.files(folder) == {}
    assert not any("old copy" in c.value for c in at.caption)


@needs_pg
@needs_s3
def test_the_storage_page_keeps_the_login_after_a_failure(s, folder, monkeypatch):
    old_copy(s, "orc", folder)
    at = open_page(s, "storage")
    with monkeypatch.context() as m:
        m.setenv("AWS_SECRET_ACCESS_KEY", "wrong-secret")
        next(b for b in at.button if b.key == "old_in_s3_delete").click().run()
        for _ in range(2):                                            # also after a later click somewhere
            assert at.error and any(c.value.startswith("S3 login") for c in at.caption) and not at.exception
            at.run()
    next(b for b in at.button if b.key == "old_in_s3_delete").click().run()
    assert not at.error and dropped.waiting_in_s3(s) == 0


@needs_pg
@needs_s3
def test_the_overview_says_what_was_deleted_in_s3_meanwhile(s, folder):
    old_copy(s, "orc", folder)
    at = open_page(s, "")
    assert not any("Deleted" in i.value for i in at.info)
    dropped.clean_s3(s)                                               # as a conversion or a query does
    assert any("Deleted 1 old copy" in i.value for i in at.run().info)


@needs_pg
@needs_rights
def test_what_was_deleted_is_still_said_while_another_copy_has_a_problem(s, monkeypatch):
    old_copy(s, "lance")
    data = s.out_dir / "lance" / "t.lance" / "data"
    data.chmod(0)
    try:
        at = open_page(s, "")
        monkeypatch.setitem(dropped._unseen, str(s.warehouse), dropped.Cleaned(deleted=2, bytes=50))     # a conversion to S3
        for _ in range(3):
            at.run()
            assert "Deleted 2 old copies" in at.info[0].value and at.info[0].value.count("couldn't be deleted") == 1
    finally:
        data.chmod(0o700)
    assert "couldn't be deleted" not in at.run().info[0].value and "Deleted 1 old copy" in at.info[0].value


@needs_pg
@needs_s3
def test_the_storage_page_with_half_a_login(s, folder, monkeypatch):
    old_copy(s, "orc", folder)
    at = open_page(s, "storage")
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY")
    next(b for b in at.button if b.key == "old_in_s3_delete").click().run()
    assert not at.exception and "secret_access_key" in at.error[0].value and dropped.waiting_in_s3(s) == 1


def test_an_open_engine_tries_again_but_not_with_every_query(s, monkeypatch):
    from pg2lake.query import engines

    answers = [dropped.Cleaned(problems=["no"]), dropped.Cleaned()]
    monkeypatch.setattr(dropped, "clean_s3", lambda settings: answers.pop(0))
    duck = engines.DuckDBEngine(s)
    duck._clean_old(), duck._clean_old()
    assert len(answers) == 1
    duck.clean_again -= engines.CLEAN_AGAIN_S
    duck._clean_old(), duck._clean_old()                              # the last would fail: there is no answer left
    assert not answers
