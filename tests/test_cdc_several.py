"""Several replications of one connection, against a real Postgres (see test_cdc_postgres.py)."""

import json
import time

import pytest
from test_app_cdc import app, click
from test_app_history import go_to, metrics, open_page
from test_cdc_postgres import FILL, SIMPLE, URL, src  # noqa: F401  (src is a fixture)

from pg2lake.cdc import CDCError, background, change_log, history, replications, state
from pg2lake.cli.main import main
from pg2lake.connection import connections, workspaces
from pg2lake.connection.config import make_settings
from pg2lake.copies import disk_use, lakehouse
from pg2lake.maintenance import repair

live = pytest.mark.skipif(not URL, reason="set PG2LAKE_TEST_CDC_PG to a disposable Postgres with wal_level=logical")
KEYLESS = ("CREATE TABLE t (a int, v text)", "INSERT INTO t SELECT i % 9, 'x' FROM generate_series(1, 50) i")


def test_names_and_folders(tmp_path):
    s = make_settings("postgresql://me@db.example.com/shop", home=tmp_path)
    one = workspaces.workspace(s, "backup")
    assert one.warehouse == s.warehouse / "cdc-replications" / "backup" and not s.warehouse.exists()
    assert (workspaces.name_of(one), workspaces.name_of(s)) == ("backup", "main")
    assert workspaces.project(one) == s == workspaces.workspace(one, "main") and workspaces.workspace(one, "backup") == one
    assert workspaces.target_of(one) == "iceberg@backup" and workspaces.of_target(s, "iceberg@backup") == one
    assert workspaces.of_target(s, "iceberg") == workspaces.of_target(one, "parquet") == s
    for bad in ("", "..", "../x", "a/b", "A", "a b", "a@b", "a'b", "a.b", "-a", "x" * 31):
        with pytest.raises(ValueError, match="can't be called"):
            workspaces.workspace(s, bad)
    assert replications.active(s) == {} and not s.warehouse.exists()          # looking creates nothing


def targets(src, **options):  # noqa: F811
    """{copy: status} of a check of table t."""
    return {r["target"]: r["status"] for r in src.lake.verify("t", **options)}


@live
def test_the_same_table_in_two_places(src, tmp_path):  # noqa: F811
    src.sql(SIMPLE, FILL, "CREATE TABLE u (id int PRIMARY KEY)", "INSERT INTO u VALUES (1)")
    backup, s = src.lake.cdc("backup"), src.lake.settings
    src.cdc.init(["t"])
    src.sql("INSERT INTO t VALUES (9001, 'between', 1)")
    backup.init(["t", "u"], folder=str(tmp_path / "disk"), every_s=5)
    src.lake.convert("t")
    assert src.slots() == 2 and lakehouse.versions(s) != lakehouse.versions(backup.settings)

    src.sql("UPDATE t SET v = 'later' WHERE id <= 5", "DELETE FROM t WHERE id = 6")
    assert backup.run_once()["tables"]["t"]["changes"] == 6                     # each has its own place in the log
    count = "SELECT count(*) FROM t WHERE v = 'later'"
    assert src.lake.sql(count, "iceberg") == [{"count_star()": 0}]
    assert src.lake.sql(count, "iceberg@backup") == [{"count_star()": 5}]
    assert src.cdc.run_once()["tables"]["t"]["changes"] == 7

    src.sql("UPDATE t SET v = 'again' WHERE id = 1")                              # verify brings each up to date itself
    both = {"Iceberg (Parquet)": "matched", "Iceberg (backup)": "matched", "Parquet": "outdated",
            "Iceberg (Parquet) · ClickHouse": "matched", "Iceberg (backup) · ClickHouse": "matched", "Parquet · ClickHouse": "outdated"}
    assert targets(src, engines="duckdb,clickhouse") == both
    assert targets(src, targets=["iceberg@backup"]) == {"Iceberg (backup)": "matched"}
    times = src.lake.query("SELECT count(*), max(v) FROM t", targets=["iceberg", "iceberg@backup"], runs=1)
    assert {r["key"]: r["match"] for r in times} == {"postgres": "reference", "iceberg": "yes", "iceberg@backup": "yes"}
    assert {r["format"] for r in disk_use.report(s, "t")} == {"postgres", "parquet", "iceberg", "iceberg@backup"}

    # Snapshots, the change log and the settings are their own too.
    kept = backup.snapshot("mine")
    assert not any(x.name == "mine" for x in history.snapshots(s.warehouse)) and kept.tables.keys() == {"t", "u"}
    assert len(change_log.read(s, "t")) == 8 and len(change_log.read(backup.settings, "t")) == 7
    assert (state.load(s.warehouse).every_s, state.load(backup.settings.warehouse).every_s) == (60, 5)

    src.cdc.drop()
    assert src.slots() == 1 and set(replications.active(s)) == {"backup"}
    src.sql("DELETE FROM t WHERE id = 2")
    backup.run_once()
    assert targets(src, targets=["iceberg@backup"]) == {"Iceberg (backup)": "matched"}
    assert src.lake.sql("SELECT count(*) AS n FROM t", "iceberg") == [{"n": 5000}]      # stays as it was
    src.cdc.init(["t"], replace=True)
    assert targets(src, targets=["iceberg", "iceberg@backup"]) == {"Iceberg (Parquet)": "matched", "Iceberg (backup)": "matched"}


@live
def test_maintenance_repairs_one_without_touching_the_other(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    backup = src.lake.cdc("backup")
    src.cdc.init(["t"]), backup.init(["t"], retention_s=0)
    for i in range(3):
        src.sql(f"INSERT INTO t VALUES ({9000 + i}, 'x', 1)")
        backup.run_once()
    before = lakehouse.versions(src.lake.settings)
    rewrite = repair.Action("rewrite", "", "", {"target_file_size": 32 * 1024**2})
    done = repair.apply(backup.settings, "t", [rewrite, repair.Action("remove_orphans", "", "")], retention_s=0)
    assert done.verified and done.before["files"] == 4 and done.after["files"] == 1
    assert lakehouse.versions(src.lake.settings) == before
    assert set(targets(src).values()) == {"matched"}


@live
@pytest.mark.parametrize("first", ["main", "backup"])
def test_the_applications_updates_work_until_the_last_one_is_removed(src, first):  # noqa: F811
    """Without a primary key, Postgres refuses updates to a published table unless REPLICA IDENTITY is FULL."""
    src.sql(*KEYLESS)
    both = {"main": src.lake.cdc(), "backup": src.lake.cdc("backup")}
    both["main"].init(["t"]), both["backup"].init(["t"])
    assert src.identity("t") == "f"
    both.pop(first).drop()
    assert src.identity("t") == "f"
    src.sql("UPDATE t SET v = 'y' WHERE a = 3")
    left = next(iter(both.values()))
    assert left.run_once()["tables"]["t"]["changes"] == 6
    left.drop()
    assert src.identity("t") == "d" and src.slots() == 0
    src.sql("UPDATE t SET v = 'z' WHERE a = 3")


@live
def test_a_setup_that_fails_leaves_nothing_and_harms_nobody(src, tmp_path, monkeypatch):  # noqa: F811
    from pg2lake.cdc import iceberg

    src.sql(*KEYLESS)
    src.cdc.init(["t"], folder=str(tmp_path / "disk"))
    s, backup = src.lake.settings, src.lake.cdc("backup")
    with pytest.raises(ValueError, match="the replication main made"):
        backup.init(["t"], folder=str(tmp_path / "disk"))
    with pytest.raises(ValueError, match="managed by pg2lake"):
        backup.init(["t"], folder=str(s.warehouse))
    with pytest.raises(CDCError, match="no such table|Not ready"):
        backup.init(["nothing"])
    with monkeypatch.context() as patch:
        patch.setattr(iceberg, "create_table", lambda *a, **k: 1 / 0)
        with pytest.raises(ZeroDivisionError):
            backup.init(["t"])
    assert list(workspaces.every(s)) == ["main"] and src.slots() == 1 and src.identity("t") == "f"
    src.sql("UPDATE t SET v = 'y'")
    src.check("t")
    with pytest.raises(CDCError, match="already set up for t.*--replication NAME"):
        src.cdc.init(["t"])


@live
def test_schedules_are_separate(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    backup, s = src.lake.cdc("backup"), src.lake.settings
    src.cdc.init(["t"], every_s=.2), backup.init(["t"], every_s=.2)

    def status():
        return {r.name: r.status for r in replications.listing(s)[0]}

    try:
        background.start(s), background.start(backup.settings)
        assert status() == {"main": "running", "backup": "running"}
        assert background.stop(s) and status() == {"main": "not running", "backup": "running"}
        src.sql("DELETE FROM t WHERE id = 1")
        deadline = time.time() + 20
        while not change_log.read(backup.settings, "t") and time.time() < deadline:
            time.sleep(.1)
        assert len(change_log.read(backup.settings, "t")) == 1 and not change_log.read(s, "t")
    finally:
        background.stop(s), background.stop(backup.settings)


@live
def test_verify_says_where_each_copy_is(src, tmp_path, press):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=str(tmp_path / "one")), src.lake.cdc("backup").init(["t"], folder=str(tmp_path / "two"))
    src.lake.convert("t")
    folders = {"Iceberg (Parquet)": f"{tmp_path}/one/{src.schema}/t", "Iceberg (backup)": f"{tmp_path}/two/{src.schema}/t",
               "Parquet": str(src.lake.settings.out_dir / "parquet" / "t")}
    at = open_page(src.lake.settings, "verify")
    assert at.dataframe[0].value["destination"].tolist() == ["This computer"]
    press(at)
    assert at.selectbox[0].label == "Source" and at.selectbox[0].options == [f"🐘 {connections.default_name(src.lake.settings)}"]
    assert src.schema in at.caption[0].value.replace("\\", "")
    assert at.multiselect[0].options == [f"{copy} · This computer" for copy in folders]
    at.multiselect[0].set_value(["iceberg@backup"]).run()
    click(at, "Check now")
    now = at.dataframe[0].value.drop_duplicates("copy").set_index("copy")
    now = now[~now.index.str.contains("ClickHouse")]
    assert dict(now["destination"]) == folders
    assert now["result"].to_dict() == {"Iceberg (Parquet)": "not checked", "Iceberg (backup)": "✓ identical", "Parquet": "not checked"}
    press(at)                                                                     # the check just made
    assert set(at.dataframe[0].value["destination"]) == {folders["Iceberg (backup)"]}
    assert {r["target"]: r["location"] for r in src.lake.verify("t", engines="duckdb")} == folders
    assert {r["target"]: r["location"] for r in src.lake.checks("t")[0]["copies"]} == folders


@live
def test_command_line(src, capsys):  # noqa: F811
    src.sql(SIMPLE, FILL)
    where = ["--url", URL, "--schema", src.schema, "--home", str(src.lake.settings.home)]

    def run(*args):
        """What the command prints, or its error."""
        capsys.readouterr()
        try:
            main([*args, *where])
        except SystemExit as e:
            shown = capsys.readouterr()
            return f"exit {e.code}: {shown.out}{shown.err}"
        return capsys.readouterr().out

    assert "No replications yet" in run("cdc", "list")
    assert "cdc run --replication backup`" in run("cdc", "init", "t", "--replication", "backup")
    src.sql("DELETE FROM t WHERE id = 1")
    assert "1 change" in run("cdc", "run", "--once")                             # the only one needs no name
    run("cdc", "init", "t")
    for action in ("run", "drop", "snapshot", "history"):
        assert "several replications: main, backup" in run("cdc", action)
    for action in ("list", "status"):
        assert [line.split()[0] for line in run("cdc", action).splitlines()] == ["name", "main", "backup"]
    assert "#1" in run("cdc", "history", "--replication", "backup")
    assert "every 9" in run("cdc", "set", "--every", "9s", "--replication", "backup")
    assert "no replication called other" in run("cdc", "status", "--replication", "other")
    assert "can't be called" in run("cdc", "init", "t", "--replication", "../x")
    assert "Iceberg (backup)" in (checked := run("verify", "t", "--formats", "iceberg@backup")) and "(Parquet)" not in checked
    one = run("verify", "t", "--replication", "backup", "--engines", "duckdb")
    assert one.startswith("Source: Postgres, ") and one.count("✓") == 1 and "Iceberg (backup)" in one
    assert f"In {src.lake.settings.warehouse}/cdc-replications/backup/{src.schema}/t" in one
    assert "no replication called other. There are: main, backup" in run("verify", "t", "--replication", "other")
    assert "not both" in run("verify", "t", "--replication", "main", "--formats", "parquet")
    reports = json.loads(run("maintenance", "--json"))
    assert [(r["table"], r["replication"]) for r in reports] == [("t", "main"), ("t", "backup")]
    assert "t (backup): " in run("maintenance", "t", "--replication", "backup") and "(replication backup)" in run("tables")
    assert "✓ t" in run("cdc", "drop", "--replication", "backup") and "backup" not in run("cdc", "list")


@live
def test_a_second_one_from_the_page(src, press):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    s = src.lake.settings
    at = app(s)
    assert metrics(at)["Replications"] == "1" and list(at.dataframe[0].value["name"]) == ["main"]
    click(at, "New replication")
    assert at.text_input[0].value == "replication-2"
    for bad, why in (("main", "already a replication"), ("My Backup", "can't be called")):
        at.text_input[0].input(bad).run()
        assert why in at.error[0].value and next(b for b in at.button if b.label == "Next").disabled
    at.text_input[0].input("one").run()
    at.multiselect[0].select("t").run()
    click(at, "Next"), click(at, "Next")
    assert at.text_input[0].value.endswith("cdc-replications/one")
    click(at, "Back"), click(at, "Back")
    at.text_input[0].input("backup").run()                                         # the default folder follows the name
    click(at, "Next"), click(at, "Next")
    assert at.text_input[0].value.endswith("cdc-replications/backup") and not at.error
    click(at, "Next"), click(at, "Next")
    assert "**Name:** backup" in at.markdown[-1].value + at.markdown[1].value
    next(c for c in at.checkbox if c.label.startswith("Start")).uncheck().run()
    click(at, "Take the first snapshot")
    assert not at.error and at.subheader[0].value == "backup" and at.metric[0].value == "Not running"
    click(at, "All replications")
    assert list(at.dataframe[0].value["name"]) == ["main", "backup"]

    src.sql("DELETE FROM t WHERE id <= 3")
    src.lake.cdc("backup").run_once()
    at = open_page(s, "snapshots")
    assert at.selectbox[0].options == ["main", "backup"] and metrics(at)["Snapshots"] == "1"
    at.selectbox[0].select("backup").run()
    assert metrics(at)["Snapshots"] == "2"
    go_to(at, "changes")                                                           # the choice is kept
    assert at.selectbox[0].value == "backup" and metrics(at)["Deleted"] == "3"
    for path in ("tables", "history", "convert", "verify", "query", "benchmark", "storage", "maintenance"):
        go_to(at, path)
        assert not at.error, path
    assert at.selectbox[0].options == ["t", "t (backup)"]
    at.selectbox[0].select_index(1).run()
    assert not at.error and not at.exception and metrics(at)["Snapshots"] == "2"
    go_to(at, "tables")
    press(at)
    copies = at.dataframe[-1].value
    assert list(copies["copy"]) == ["Iceberg (Parquet)", "Iceberg (backup)"] and set(copies["status"]) == {"ready"}

    at = app(s)
    press(at, 1)
    next(c for c in at.checkbox if c.label.startswith("I understand")).check().run()
    click(at, "Stop replicating")
    assert list(at.dataframe[0].value["name"]) == ["main"] and src.slots() == 1
