"""Snapshot history and the change log, against a real Postgres (see test_cdc_postgres.py for the container).

Every expectation is worked out from what the test did to Postgres, never from pg2lake's own records.
"""

import time
from datetime import UTC, datetime

import pytest
from test_cdc_postgres import FILL, SIMPLE, TYPES, URL, src  # noqa: F401  (src is a fixture)

from pg2lake.cdc import CDCError, background, change_log, history, iceberg, state, versions
from pg2lake.sources.postgres import replication as postgres
from pg2lake.sources.postgres.pgoutput import UNCHANGED

pytestmark = pytest.mark.skipif(not URL, reason="set PG2LAKE_TEST_CDC_PG to a disposable Postgres with wal_level=logical")


def log(src, **filters):  # noqa: F811
    """The change log of table t, oldest first, which is easier to compare with a list of statements."""
    return change_log.read(src.lake.settings, "t", **filters)[::-1]


def short(change):
    """(operation, id and v before, id and v after)."""
    return change.operation, *[v and (v["id"], v["v"]) for v in (change.before, change.after)]


def test_every_change_is_logged_with_its_values_and_time(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    before = src.con.execute("SELECT clock_timestamp()").fetchone()[0]
    src.sql("INSERT INTO t VALUES (9001, 'new', 1)", "UPDATE t SET v = 'one' WHERE id = 1",
            "BEGIN", "UPDATE t SET v = 'two' WHERE id = 1", "UPDATE t SET id = 9002 WHERE id = 1", "COMMIT",
            "DELETE FROM t WHERE id = 9002", "DELETE FROM t WHERE id = 2")
    xid = src.con.execute("SELECT pg_current_xact_id()::text::bigint").fetchone()[0]
    after = src.con.execute("SELECT clock_timestamp()").fetchone()[0]
    src.cdc.run_once()

    changes = log(src)
    assert [short(c) for c in changes] == [
        ("insert", None, ("9001", "new")), ("update", ("1", "row 1"), ("1", "one")),
        ("update", ("1", "one"), ("1", "two")), ("update", ("1", "two"), ("9002", "two")),
        ("delete", ("9002", "two"), None), ("delete", ("2", "row 2"), None)]
    assert changes[1].changed_columns == ["v"] and changes[1].after["n"] == "1.25"
    assert changes[3].old_key == {"id": "1"} and changes[3].key == {"id": "9002"}
    assert all(before <= c.committed_at <= after for c in changes)
    ids = [c.transaction_id for c in changes]
    assert ids == sorted(ids) and ids[2] == ids[3] and len(set(ids)) == 5 and max(ids) < xid
    assert [c.number for c in changes] == [1, 1, 1, 2, 1, 1]
    positions = [c.lsn for c in changes]
    assert positions == sorted(positions) and all(c.lsn <= c.commit_lsn for c in changes)

    assert [short(c)[0] for c in log(src, key="9002")] == ["update", "delete"]
    assert [short(c)[0] for c in log(src, key="1")] == ["update"] * 3      # found by the old key too
    assert len(log(src, operations=["delete"])) == 2 and len(log(src, limit=4)) == 4


def test_the_stored_message_says_the_same_as_the_log(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    src.sql("UPDATE t SET v = 'x', n = 7.5 WHERE id = 3", "DELETE FROM t WHERE id = 3", "TRUNCATE t")
    src.cdc.run_once()
    update, delete, truncate = [change_log.explain_message(c) for c in log(src)]
    assert update == {"message": "UPDATE", "old": None, "new": {"id": "3", "v": "x", "n": "7.50"}}
    assert delete["message"] == "DELETE" and delete["old"]["id"] == "3" and truncate["message"] == "TRUNCATE"


def test_every_type_and_large_unchanged_values_are_logged_exactly(src):  # noqa: F811
    columns = ", ".join(f"{name} {sql_type}" for name, (sql_type, _) in TYPES.items())
    first, second = ([v[i] for _, v in TYPES.values()] for i in (0, 1))
    marks = ", ".join(["%s"] * len(TYPES))
    src.sql("CREATE TYPE mood AS ENUM ('ok', 'sad')", f"CREATE TABLE t (id int PRIMARY KEY, {columns}, big text)",
            "ALTER TABLE t ALTER COLUMN big SET STORAGE EXTERNAL")
    big = "x" * 20_000
    src.con.execute(f"INSERT INTO t VALUES (1, {marks}, %s)", (*first, big))
    src.cdc.init(["t"])
    settings, names = src.lake.settings, list(TYPES)
    original = versions.read(settings, "t", versions.current(settings, "t")[0]).to_pylist()[0]
    src.con.execute(f"UPDATE t SET ({', '.join(names)}) = ROW({marks}) WHERE id = 1", second)
    src.con.execute(f"UPDATE t SET ({', '.join(names)}) = ROW({marks}) WHERE id = 1", first)
    src.cdc.run_once()
    there, back = log(src)
    assert there.before == back.after and there.after == back.before     # copy text and log text agree
    assert there.before["big"] == there.after["big"] == original["big"] == big
    assert change_log.explain_message(there)["new"]["big"] is UNCHANGED
    assert set(there.changed_columns) <= set(names) and there.changed_columns


def test_snapshots_have_times_counts_and_openable_data(src):  # noqa: F811
    src.sql(SIMPLE, FILL, "CREATE TABLE u (id int PRIMARY KEY)")
    src.cdc.init(["t", "u"], retention_s=0)
    settings = src.lake.settings
    src.sql("DELETE FROM t WHERE id <= 10", "INSERT INTO u VALUES (1), (2)")
    kept = src.cdc.snapshot("  before cleanup ")
    unchanged = src.cdc.snapshot()
    src.cdc.run_once()                                              # nothing new: no record
    for i in range(3):
        src.sql(f"UPDATE t SET v = '{i}' WHERE id = 100", f"INSERT INTO u VALUES ({i + 10})")
        time.sleep(.01)
        src.cdc.run_once()

    found = history.snapshots(settings.warehouse)
    assert [s.kind for s in found] == ["scheduled"] * 3 + ["manual"] * 2 + ["first"]
    assert all(s.status == "done" for s in found)
    assert [s.captured_at for s in found] == sorted((s.captured_at for s in found), reverse=True)
    clock = src.con.execute("SELECT clock_timestamp()").fetchone()[0]
    assert abs((clock - datetime.fromtimestamp(found[0].captured_at, UTC)).total_seconds()) < 30
    assert [s.position for s in found] == sorted((s.position for s in found), reverse=True)

    assert kept.name == "before cleanup" and kept.keep and kept.transactions == 2
    assert (kept.tables["t"].rows, kept.tables["t"].deletes, kept.tables["u"].inserts) == (4990, 10, 2)
    assert unchanged.changes == 0 and unchanged.tables["t"].version == kept.tables["t"].version
    assert len(change_log.read(settings, "t", snapshot_id=kept.id)) == 10

    # Retention 0 removed the first version, but not the kept one, and it still shows the old data.
    assert found[-1].tables["t"].version not in versions.available(settings, "t")
    old = versions.read(settings, "t", kept.tables["t"].version, limit=10_000)
    assert old.num_rows == 4990 and "row 100" in old["v"].to_pylist()
    for s in (kept, unchanged):
        src.cdc.delete_snapshot(s.id)
    src.cdc.run_once()
    assert kept.tables["t"].version not in versions.available(settings, "t")
    with pytest.raises(CDCError, match="no snapshot"):
        src.cdc.delete_snapshot(kept.id)
    src.same("t", "u")


@pytest.mark.parametrize("where", ["before the commit", "after the commit", "before listing"])
def test_a_crash_never_loses_or_repeats_a_logged_change(src, monkeypatch, where):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    src.sql("UPDATE t SET v = 'a' WHERE id <= 3")

    def crash(*_, **__):
        raise RuntimeError("crash")

    target = {"before the commit": (iceberg, "_new_rows_sql"), "after the commit": (postgres, "confirm"),
              "before listing": (history, "add_change_file")}[where]
    with monkeypatch.context() as m:
        m.setattr(*target, crash)
        with pytest.raises(RuntimeError, match="crash"):
            src.cdc.run_once()
    src.sql("UPDATE t SET v = 'b' WHERE id = 1")
    src.cdc.run_once()
    assert [(c.key["id"], c.before["v"], c.after["v"]) for c in log(src)] == [
        ("1", "row 1", "a"), ("2", "row 2", "a"), ("3", "row 3", "a"), ("1", "a", "b")]
    found = history.snapshots(src.lake.settings.warehouse)
    assert sum(s.changes for s in found) == 4 and "running" not in [s.status for s in found]
    src.same("t")


def test_merging_and_expiring_log_files(src, monkeypatch):  # noqa: F811
    monkeypatch.setattr(change_log, "MERGE_AT", 4)
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    settings = src.lake.settings
    for i in range(6):
        src.sql(f"UPDATE t SET v = '{i}' WHERE id = {i + 1}")
        src.cdc.run_once()
    files = history.change_files(settings.warehouse, "t")
    on_disk = {str(p) for p in change_log.folder(settings, "t").glob("*.parquet")}
    assert len(files) == 3 and {f.path for f in files} == on_disk
    assert [c.after["v"] for c in log(src)] == list("012345")
    second = history.snapshots(settings.warehouse)[-3]
    assert [c.after["v"] for c in log(src, snapshot_id=second.id)] == ["1"]
    src.cdc.configure(history_s=0)
    src.cdc.run_once()
    assert log(src) == [] and not any(change_log.folder(settings, "t").iterdir())


def test_pending_shows_the_log_without_applying_it(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    assert src.cdc.pending() == []
    src.sql("UPDATE t SET v = 'x' WHERE id = 1", "DELETE FROM t WHERE id = 2")
    for _ in range(2):
        assert [(t, c.operation, c.key) for t, c in src.cdc.pending()] == [("t", "update", ("1",)), ("t", "delete", ("2",))]
    assert len(src.cdc.pending(limit=1)) == 1
    assert src.cdc.run_once()["tables"]["t"]["changes"] == 2 and src.cdc.pending() == []


def test_background_run_follows_the_schedule_and_stops(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], every_s=3600)
    settings = src.lake.settings
    background.start(settings)
    try:
        background.start(settings)                                  # a second start changes nothing
        deadline = time.time() + 20
        while state.load(settings.warehouse).last_run is None and time.time() < deadline:
            time.sleep(.1)
        src.sql("UPDATE t SET v = 'x' WHERE id = 1")
        src.cdc.configure(every_s=.5)                               # not after an hour: straight away
        while not log(src) and time.time() < deadline:
            time.sleep(.1)
        assert len(log(src)) == 1
        password = "postgres:test@"
        assert password not in background.output_file(settings).read_text()
    finally:
        assert background.stop(settings)
    assert not state.runner_active(settings.warehouse)
    with pytest.raises(CDCError, match="interval"):
        src.cdc.configure(every_s=0)


def test_doctor_does_not_remove_a_kept_snapshot(src):  # noqa: F811
    from pg2lake.copies.details import lakehouse
    from pg2lake.doctor import health, maintenance

    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    kept = src.cdc.snapshot("keep me")
    for i in range(3):
        src.sql(f"UPDATE t SET v = '{i}' WHERE id = 1")
        src.cdc.run_once()
    settings = src.lake.settings
    facts = health.gather(lakehouse.get_catalog(settings).load_table((src.schema, "t")), name="t")
    maintenance.apply(settings, "t", maintenance.plan(facts, health.diagnose(facts), retention_s=0))
    assert versions.read(settings, "t", kept.tables["t"].version, limit=10_000).num_rows == 5000
    assert len(versions.available(settings, "t")) == 2                # the kept one and the current one


def test_command_line(src, capsys):  # noqa: F811
    from pg2lake.cli.main import main

    src.sql(SIMPLE, FILL)
    settings = src.lake.settings
    where = ["--url", settings.dsn, "--schema", settings.schema, "--home", str(settings.home)]

    def cdc(*args):
        """The output of `pg2lake cdc ...`."""
        main(["cdc", *args, *where])
        return capsys.readouterr().out

    assert "5,000 rows" in cdc("init", "t", "--every", "5m")
    saved = state.load(settings.warehouse)
    assert (saved.every_s, saved.retention_s, saved.history_s) == (300, 3600, 30 * 86400)
    src.sql("UPDATE t SET v = 'x' WHERE id = 1")
    assert "1 new change" in cdc("snapshot", "--name", "before import")
    listed = cdc("history")
    assert "manual" in listed and "before import" in listed and "first" in listed
    changes = cdc("changes", "t", "--key", "1")
    assert "v: 'row 1' -> 'x'" in changes and "transaction" in changes and cdc("changes", "t", "--key", "2") == ""
    assert "every 1 hour" in cdc("set", "--every", "1h")
    assert state.load(settings.warehouse).retention_s == 3600
    for wrong, reason in ((["set"], "--every"), (["changes"], "one table"), (["history", "t"], "no table names")):
        with pytest.raises((SystemExit, ValueError)):
            main(["cdc", *wrong, *where])
        output = capsys.readouterr()
        assert not output.err or reason in output.err
