"""CDC.start_over: all tables are copied again in place of the old copies, for each kind of source."""

import shutil
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from types import SimpleNamespace

import pytest
from test_cdc_postgres import FILL, S3, SIMPLE, URL, s3_folder, src  # noqa: F401  (src is a fixture)

import pg2lake
from pg2lake.cdc import CDC, CDCError, destination, history, iceberg, move, replications, state
from pg2lake.connection.config import make_settings
from pg2lake.sources import logs
from pg2lake.sources.changes import LogBroken
from pg2lake.storage import s3

live = pytest.mark.skipif(not URL, reason="set PG2LAKE_TEST_CDC_PG to a disposable Postgres with wal_level=logical")


@live
def test_after_a_table_was_altered(src):  # noqa: F811
    """The settings stay, the new column arrives, and changes after it too. Earlier snapshots are still listed."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], every_s=77, retention_s=120, history_s=9000, target_file_size="3MB")
    src.cdc.snapshot("mine")
    s = src.lake.settings
    src.sql("ALTER TABLE t ADD COLUMN extra int DEFAULT 5")
    with pytest.raises(CDCError, match="added extra.*cdc init"):
        src.cdc.run_once()
    error = state.load(s.warehouse).last_error
    assert "added extra" in error["reason"] and "cdc" not in error["reason"]
    src.cdc.start_over()
    p = state.load(s.warehouse)
    assert (p.every_s, p.retention_s, p.history_s, p.last_error, p.state) == (77, 120, 9000, None, "replicating")
    assert iceberg.target_bytes(s, "t") == 3 << 20 and src.slots() == 1
    src.sql("UPDATE t SET extra = 6 WHERE id < 9")
    src.cdc.run_once()
    src.same("t")
    assert "mine" in [snapshot.name for snapshot in history.snapshots(s.warehouse)]


@live
def test_after_the_slot_was_lost(src):  # noqa: F811
    """Status says why, and the new copy has what was missed."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    s = src.lake.settings
    src.sql(f"SELECT pg_drop_replication_slot('{state.load(s.warehouse).slot}')", "DELETE FROM t WHERE id < 50")
    assert "is gone" in src.cdc.status()["why_lost"]
    src.cdc.start_over()
    assert not src.cdc.status()["why_lost"]
    src.same("t")


@live
@pytest.mark.parametrize("step", ["write_snapshots", "create_table"])
def test_a_failure_can_be_tried_again(src, monkeypatch, step):  # noqa: F811
    """The replication is still there, says that it has to be copied again, and nothing is left in Postgres."""
    src.sql(SIMPLE, FILL, "CREATE TABLE u (id int PRIMARY KEY)", "INSERT INTO u VALUES (1)")
    src.cdc.init(["t", "u"], every_s=77)
    s, real, calls = src.lake.settings, getattr(iceberg, step), []

    def fails(*args, **more):
        """The second table's part of it fails."""
        calls.append(1)
        if step == "write_snapshots" or len(calls) == 2:
            raise OSError("disk full")
        return real(*args, **more)

    with monkeypatch.context() as patch, pytest.raises(OSError, match="disk full"):
        patch.setattr(iceberg, step, fails)
        src.cdc.start_over()
    p = state.load(s.warehouse)
    assert (p.tables, p.every_s, p.state) == (["t", "u"], 77, "replicating") and "disk full" in p.last_error["reason"]
    assert src.slots() == 0 and src.cdc.status()["why_lost"]
    with pytest.raises(CDCError):
        src.cdc.run_once()
    assert state.load(s.warehouse).last_error["reason"]             # still, also after a run
    src.sql("INSERT INTO u VALUES (2)")
    src.cdc.start_over()
    src.same("t"), src.same("u")
    src.cdc.run_once()


@live
def test_nothing_is_touched_if_it_cannot_begin(src):  # noqa: F811
    """While the schedule runs, or if a table can't be replicated any more, the replication stays as it was."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    s = src.lake.settings
    before = state.load(s.warehouse)
    with state.runner(s.warehouse), pytest.raises(CDCError, match="Stop it first"):
        src.cdc.start_over()
    src.sql("ALTER TABLE t ADD COLUMN odd interval")
    with pytest.raises(CDCError, match="interval"):
        src.cdc.start_over()
    assert state.load(s.warehouse) == before and src.slots() == 1
    src.sql("ALTER TABLE t DROP COLUMN odd", "DELETE FROM t WHERE id = 1")
    src.cdc.run_once()
    src.same("t")


@live
@pytest.mark.parametrize("step", ["plan", "write_snapshots", "create_table"])
@pytest.mark.parametrize("cut", ["killed", "connection lost"])
def test_cut_off_anywhere(src, monkeypatch, step, cut):  # noqa: F811
    """`killed`: nothing is cleaned up. Without a connection, cleaning up fails. The settings stay, and trying again leaves one slot."""
    src.sql(SIMPLE, FILL, "CREATE TABLE u (v int)", "INSERT INTO u VALUES (1)")            # u: REPLICA IDENTITY FULL is set
    src.cdc.init(["t", "u"], every_s=77, target_file_size="3MB")
    s, where = src.lake.settings, src.cdc.source if step == "plan" else iceberg
    real, calls, connect, pids = getattr(where, step), [], src.cdc.source.connect, []

    @contextmanager
    def noted(settings):
        """The source's connect, noting which connection it is."""
        with connect(settings) as conn:
            pids.append(conn.info.backend_pid)
            yield conn

    def cut_off(*args, **more):
        """It ends here, for create_table with one of two tables done."""
        calls.append(1)
        if step == "create_table" and len(calls) == 1:
            return real(*args, **more)
        if cut == "connection lost":
            src.sql(f"SELECT pg_terminate_backend({pids[0]})")
        raise RuntimeError("the real cause")

    with monkeypatch.context() as patch, pytest.raises(RuntimeError, match="the real cause"):
        patch.setattr(where, step, cut_off)
        patch.setattr(src.cdc.source, "connect", noted)
        if cut == "killed":
            patch.setattr(src.cdc, "_undone", lambda *_: False)
        src.cdc.start_over()
    p = state.load(s.warehouse)
    assert p.needs_new_copy and (p.tables, p.every_s) == (["t", "u"], 77)
    assert replications.listing(s)[0][0].status in (replications.FAILED, replications.LOST)
    assert "Copying the tables again" in p.needs_new_copy and (p.state == "snapshot") == (step != "plan")      # what is left is noted
    with pytest.raises(CDCError, match="Copying the tables again|is gone"):
        src.cdc.run_once()
    src.sql("INSERT INTO u VALUES (2)")
    CDC(s).start_over()
    p = state.load(s.warehouse)
    assert (p.every_s, p.last_error, p.state, src.slots()) == (77, None, "replicating", 1)
    assert iceberg.target_bytes(s, "t") == iceberg.target_bytes(s, "u") == 3 << 20
    src.sql("DELETE FROM u WHERE v = 1")
    src.check("t", "u")
    src.cdc.drop()
    assert src.identity("u") == "d" and src.slots() == 0


@live
@pytest.mark.parametrize("again", [False, True])
@pytest.mark.parametrize("step", ["drop_table", "register_table"])
def test_killed_while_a_table_is_replaced(src, monkeypatch, tmp_path, step, again):  # noqa: F811
    """The table isn't listed, but has files in its folder. They are removed, and nothing else that is there."""
    src.sql(SIMPLE, FILL)
    folder = {} if S3 else {"folder": str(tmp_path / "there")}
    src.cdc.init(["t"], **folder)
    if not again:
        src.cdc.drop()
    s = src.lake.settings

    def killed(*args, **more):
        """Dropping has removed the table from the list, but not yet its files."""
        if step == "drop_table":
            iceberg.get_catalog(s).drop_table((s.namespace, "t"))
        raise RuntimeError("killed")

    with monkeypatch.context() as patch, pytest.raises(RuntimeError, match="killed"):
        patch.setattr(iceberg, step, killed)
        patch.setattr(iceberg, "shutil", SimpleNamespace(rmtree=lambda *a, **k: None))
        patch.setattr(src.cdc, "_undone", lambda *_: False)
        src.cdc.start_over() if again else src.cdc.init(["t"], replace=True, **folder)
    retry = src.cdc.start_over if again else lambda: src.cdc.init(["t"], **folder)
    if not S3:
        own = tmp_path / "there" / s.namespace / "t"
        assert any(f.is_file() for f in own.rglob("*"))
        (own / "notes.txt").write_text("mine")
        with pytest.raises(ValueError, match="already has files"):
            retry()
        assert [f.name for f in own.rglob("*") if f.is_file()] == ["notes.txt"]
        (own / "notes.txt").unlink()
    retry()
    src.check("t")


@live
@pytest.mark.parametrize("project", ["same", "another"])
@pytest.mark.parametrize("ends", ["again", "drop"])
@pytest.mark.parametrize("step", ["write_snapshots", "create_table"])
def test_a_folder_that_someone_else_uses_now(src, monkeypatch, tmp_path, project, ends, step):  # noqa: F811
    """A first copy was killed before anything was in the table's folder, and another replication took it. Its files stay."""
    src.sql(SIMPLE, FILL)
    folder = s3_folder(monkeypatch) if S3 else str(tmp_path / "there")
    with monkeypatch.context() as patch, pytest.raises(RuntimeError, match="killed"):
        patch.setattr(iceberg, step, lambda *_: (_ for _ in ()).throw(RuntimeError("killed")))
        patch.setattr(src.cdc, "_undone", lambda *_: False)
        src.cdc.init(["t"], folder=folder)
    with pg2lake.connect(URL, schema=src.schema, home=tmp_path / "other") if project == "another" else nullcontext(src.lake) as lake:
        other = lake.cdc("main" if project == "another" else "other")
        other.init(["t"], folder=folder)
        if ends == "again":
            with pytest.raises(ValueError, match="already has files|holds the copy"):
                src.cdc.init(["t"], folder=folder)
        else:
            src.cdc.drop()
        src.sql("UPDATE t SET v = 'later' WHERE id < 9")
        other.run_once()
        target = "iceberg" if project == "another" else "iceberg@other"
        assert all(r["ok"] for r in lake.verify(["t"], targets=[target], engines="duckdb"))
        other.drop()


@live
@pytest.mark.parametrize("step", ["write_snapshots", "create_table", "_write_mark"])
def test_a_folder_that_is_taken_during_the_copy(src, monkeypatch, tmp_path, step):  # noqa: F811
    """Copying can take long. A folder that another project began to use meanwhile is noticed before anything there is touched, also
    if it is done at the last moment. Neither uses the other's temporary files."""
    src.sql(SIMPLE, FILL)
    where = destination if step == "_write_mark" else iceberg
    folder, real = s3_folder(monkeypatch) if S3 else str(tmp_path / "there"), getattr(where, step)
    with pg2lake.connect(URL, schema=src.schema, home=tmp_path / "other") as lake:
        other = lake.cdc()

        def meanwhile(*args):
            """The other project is faster."""
            patch.undo()
            other.init(["t"], folder=folder)
            return real(*args)

        with monkeypatch.context() as patch, pytest.raises(ValueError, match="already has files"):
            patch.setattr(where, step, meanwhile)
            src.cdc.init(["t"], folder=folder)
        assert state.load(src.lake.settings.warehouse) is None
        src.sql("DELETE FROM t WHERE id < 9")
        other.run_once()
        assert all(r["ok"] for r in lake.verify(["t"], engines="duckdb"))
        other.drop()


def put(place, content: bytes = b"theirs"):
    """Write a file, here or in S3."""
    if isinstance(place, str):
        s3.write(place, content)
    else:
        place.parent.mkdir(parents=True, exist_ok=True)
        place.write_bytes(content)


@live
@pytest.mark.parametrize("ours", [True, False])
def test_a_listed_table_without_its_files(src, monkeypatch, tmp_path, ours):  # noqa: F811
    """Its files were being deleted when that failed. What is left is ours if our mark is there. Without the mark, another project may
    have taken the folder since, and keeps its files."""
    src.sql(SIMPLE, FILL)
    folder = s3_folder(monkeypatch) if S3 else str(tmp_path / "there")
    src.cdc.init(["t"], folder=folder)
    s = src.lake.settings
    p = state.load(s.warehouse)
    root = destination.saved_folder(s, p.folder)
    own = destination.table_folder(s, root, "t")
    if S3:
        s3.delete_folder(own)
    else:
        shutil.rmtree(own)
    left = f"{own}/data/left.parquet" if S3 else own / "data" / "left.parquet"
    put(left)
    if ours:
        destination._write_mark(own, p.mark, destination.FILLING)
        p.state, p.last_error = "snapshot", {"message": "S3 was away", "reason": "S3 was away", "at": 0}
        state.save(s.warehouse, p)
        src.cdc.start_over()
        src.same("t")
        assert not (s3.exists(left) if S3 else left.exists())
        return
    src.cdc.drop()
    with pytest.raises(ValueError, match="already has files"):
        src.cdc.init(["t"], folder=folder, replace=True)
    assert s3.exists(left) if S3 else left.exists()


@live
def test_a_mark_that_was_not_written_completely(src, monkeypatch, tmp_path):  # noqa: F811
    """It is ours by its name, but doesn't allow to delete anything else."""
    s, root = src.lake.settings, s3_folder(monkeypatch) if S3 else tmp_path / "there"
    own = destination.table_folder(s, root, "t")
    other = f"{own}/data/x" if S3 else own / "data" / "x"
    destination._write_mark(own, "a", "")
    put(other)
    assert destination.mark_of(s, root, "t", "a") == ""
    assert iceberg.clear_staging(s, ["t"], root, unfinished=True, owner="a")
    assert destination.mark_of(s, root, "t", "a") is None and (s3.exists(other) if S3 else other.exists())


def test_files_that_can_not_be_deleted(tmp_path):
    """The mark stays until they are gone, so the next try can finish. The other tables are cleaned up."""
    s = make_settings("postgresql://u@localhost/x", home=tmp_path / "home")
    root = tmp_path / "there"
    for t in ("t", "u"):
        put(destination.table_folder(s, root, t) / "data" / "ours.parquet")
        destination._write_mark(destination.table_folder(s, root, t), "a", destination.FILLING)
    data = destination.table_folder(s, root, "t") / "data"
    data.chmod(0o500)
    try:
        assert not iceberg.clear_staging(s, ["t", "u"], root, unfinished=True, owner="a")
    finally:
        data.chmod(0o700)
    assert destination.mark_of(s, root, "t", "a") == destination.FILLING and destination.mark_of(s, root, "u", "a") is None
    assert iceberg.clear_staging(s, ["t", "u"], root, unfinished=True, owner="a")
    assert not data.exists() and destination.mark_of(s, root, "t", "a") is None


@live
@pytest.mark.parametrize("again", [True, False])
def test_an_earlier_copy_that_can_not_be_cleaned_up(src, monkeypatch, tmp_path, again):  # noqa: F811
    """No new plan takes its place: only the old one knows the mark. When cleaning up works again, so does the copy."""
    src.sql(SIMPLE, FILL)
    folder = s3_folder(monkeypatch) if S3 else str(tmp_path / "there")
    s = src.lake.settings
    if again:
        src.cdc.init(["t"], folder=folder)
    copy = src.cdc.start_over if again else lambda: src.cdc.init(["t"], folder=folder, replace=True)
    with monkeypatch.context() as patch, pytest.raises(RuntimeError, match="killed"):
        patch.setattr(iceberg, "unmark", lambda *_: (_ for _ in ()).throw(RuntimeError("killed")))   # the table is listed by then
        patch.setattr(CDC, "_undone", lambda *_: False)
        copy()
    left = state.load(s.warehouse)
    with monkeypatch.context() as patch:
        patch.setattr(iceberg, "unmark", lambda *_: (_ for _ in ()).throw(PermissionError("not allowed")))
        for _ in range(2):
            with pytest.raises(CDCError, match="couldn't be deleted from .*cdc drop"):
                copy()
            assert state.load(s.warehouse).mark == left.mark
    root = destination.saved_folder(s, left.folder)
    assert destination.mark_of(s, root, "t", left.mark) == destination.FILLING
    copy()
    src.same("t")
    assert destination.mark_of(s, root, "t", left.mark) is None and src.slots() == 1


@live
def test_two_projects_at_the_same_moment(src, monkeypatch, tmp_path):  # noqa: F811
    """The second makes its mark while the first is between its own mark and its check: it gives way, and only its mark goes."""
    folder = s3_folder(monkeypatch) if S3 else tmp_path / "there"
    first = src.lake.settings
    second = replace(first, warehouse=tmp_path / "second")
    real = destination.check_unused

    def together(settings, *args):
        """The second one does the same between the first one's mark and its check."""
        if settings is first:
            with pytest.raises(ValueError, match="already has files"):
                destination.mark(second, folder, "t", "b")
        real(settings, *args)

    monkeypatch.setattr(destination, "check_unused", together)
    destination.mark(first, folder, "t", "a")                                       # the second one gave way, so there is one
    assert destination.mark_of(first, folder, "t", "a") == destination.FILLING
    assert destination.mark_of(second, folder, "t", "b") is None
    assert destination.staging_folder(first, folder, "t") != destination.staging_folder(second, folder, "t")


@live
@pytest.mark.parametrize("step", ["drop_table", "register_table"])
def test_a_folder_that_was_being_filled(src, monkeypatch, tmp_path, step):  # noqa: F811
    """The first copy was killed after it marked the folder: others can't take it, and trying again leaves no mark."""
    src.sql(SIMPLE, FILL)
    folder = s3_folder(monkeypatch) if S3 else str(tmp_path / "there")
    with monkeypatch.context() as patch, pytest.raises(RuntimeError, match="killed"):
        patch.setattr(iceberg, step, lambda *_, **__: (_ for _ in ()).throw(RuntimeError("killed")))
        patch.setattr(src.cdc, "_undone", lambda *_: False)
        src.cdc.init(["t"], folder=folder)
    s = src.lake.settings
    with pg2lake.connect(URL, schema=src.schema, home=tmp_path / "other") as lake:
        with pytest.raises(ValueError, match="already has files"):
            lake.cdc().init(["t"], folder=folder)
    assert destination.mark_of(s, destination.saved_folder(s, folder), "t", state.load(s.warehouse).mark) == destination.FILLING
    src.cdc.init(["t"], folder=folder)
    own = destination.table_folder(s, destination.saved_folder(s, folder), "t")
    assert not [f for f in (s3.files(own) if S3 else map(str, own.rglob("*"))) if "unfinished" in f]
    src.check("t")


@live
def test_a_table_without_its_properties(src, monkeypatch):  # noqa: F811
    """The table was made, but saving its properties failed: the file size comes from the plan."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], target_file_size="3MB")
    s, real = src.lake.settings, iceberg.create_table

    def without(*args, **more):
        """As if the last step of create_table failed."""
        real(*args, **more)
        tbl = iceberg.get_catalog(s).load_table((s.namespace, "t"))
        with tbl.transaction() as tx:
            tx.remove_properties("write.target-file-size-bytes", iceberg.POSITION)
        raise OSError("disk full")

    with monkeypatch.context() as patch, pytest.raises(OSError):
        patch.setattr(iceberg, "create_table", without)
        src.cdc.start_over()
    src.cdc.start_over()
    assert iceberg.target_bytes(s, "t") == 3 << 20
    src.check("t")


@live
def test_after_a_move_that_was_cut_off(src, monkeypatch, tmp_path):  # noqa: F811
    """The tables were switched to the new folder, but the plan didn't know yet. The new copies go to the new folder."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=str(tmp_path / "old"))
    s, new = src.lake.settings, str(tmp_path / "new")
    with monkeypatch.context() as patch, pytest.raises(RuntimeError, match="crash"):
        patch.setattr(move, "_finish", lambda *_: (_ for _ in ()).throw(RuntimeError("crash")))
        patch.setattr(move, "_settle_after", lambda *_: None)
        src.cdc.move(new, every_s=99, delete_old=True)
    assert state.load(s.warehouse).folder != new
    src.cdc.start_over()
    p = state.load(s.warehouse)
    assert (p.folder, p.every_s) == (new, 99) and new in dict(iceberg.versions_now(s))["t"]
    src.check("t")


@live
def test_an_old_error_is_not_saved_with_new_copies(src):  # noqa: F811
    """The home page found the log lost, and meanwhile the tables were copied again."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    s = src.lake.settings
    before = state.load(s.warehouse)
    src.cdc.start_over()
    src.cdc.note_broken(LogBroken("The slot is gone"), before)
    assert state.load(s.warehouse).last_error is None
    src.cdc.note_broken(LogBroken("The slot is gone"), state.load(s.warehouse))
    assert state.load(s.warehouse).needs_new_copy == "The slot is gone"


@pytest.mark.parametrize("kind", logs.LOGS)
def test_every_source_has_its_words(kind):
    """The interface shows them without asking which source it is."""
    if kind == "mysql":
        pytest.importorskip("pymysql"), pytest.importorskip("pymysqlreplication")
    source = logs.get(kind)
    texts = vars(source.TEXTS)
    assert all(texts[name] for name in texts if name != "unlogged") and bool(texts["unlogged"]) != source.LOGS_ALL_CHANGES
