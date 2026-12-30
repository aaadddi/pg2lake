"""CDC.start_over: all tables are copied again in place of the old copies, for each kind of source."""

import pytest
from test_cdc_postgres import FILL, SIMPLE, URL, src  # noqa: F401  (src is a fixture)

from pg2lake.cdc import CDCError, history, iceberg, state
from pg2lake.sources import logs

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


@pytest.mark.parametrize("kind", logs.LOGS)
def test_every_source_has_its_words(kind):
    """The interface shows them without asking which source it is."""
    if kind == "mysql":
        pytest.importorskip("pymysql"), pytest.importorskip("pymysqlreplication")
    source = logs.get(kind)
    texts = vars(source.TEXTS)
    assert all(texts[name] for name in texts if name != "unlogged") and bool(texts["unlogged"]) != source.LOGS_ALL_CHANGES
