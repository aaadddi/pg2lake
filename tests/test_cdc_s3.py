"""Replication to S3: what can only go wrong there. Needs the Postgres of test_cdc_postgres.py and the S3 server of
test_s3.py. The other replication tests run against S3 with PG2LAKE_TEST_CDC_S3=1."""

import contextlib
import os
import threading
import time

import pytest
from test_app_cdc import app, click
from test_app_history import go_to, open_page
from test_cdc_postgres import FILL, SIMPLE, URL, src  # noqa: F401  (src is a fixture)

from pg2lake.cdc import CDCError, destination, iceberg, state, versions
from pg2lake.cdc.main import S3Unavailable
from pg2lake.copies import details, disk_use, lakehouse
from pg2lake.copies.tableformats import iceberg_metadata_refs
from pg2lake.doctor import health, maintenance
from pg2lake.query import runner
from pg2lake.query.engines import ClickHouseEngine, DuckDBEngine
from pg2lake.storage import s3, s3_copies
from pg2lake.verify import checks

from s3_server import URL as S3_URL
from s3_server import s3_folder

pytestmark = pytest.mark.skipif(not (URL and S3_URL), reason="set PG2LAKE_TEST_CDC_PG and PG2LAKE_TEST_S3")


@pytest.fixture
def folder(src, monkeypatch):  # noqa: F811
    """A folder in S3. Asked for after `src`, so the login is still there when `src` is closed."""
    return s3_folder(monkeypatch)


def unplug(monkeypatch):
    """Make S3 unreachable until the returned function is called."""
    before = os.environ.get("AWS_ENDPOINT_URL_S3")
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "http://127.0.0.1:9")
    return lambda: monkeypatch.setenv("AWS_ENDPOINT_URL_S3", before) if before else monkeypatch.delenv("AWS_ENDPOINT_URL_S3")


def table(src):  # noqa: F811
    s = src.lake.settings
    return lakehouse.get_catalog(s).load_table((s.namespace, "t"))


def test_a_table_lives_in_s3_and_can_be_repaired_and_moved(src, folder, tmp_path):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=folder + "/", retention_s=0)
    s, place = src.lake.settings, f"{folder}/{src.schema}/t"
    now = src.cdc.status()
    assert (now["destination"], now["folder"], now["every_s"]) == ("s3", folder, 300)
    assert table(src).properties["write.target-file-size-bytes"] == str(32 * 1024**2)
    kept = src.cdc.snapshot("keep")
    for i in range(4):
        src.sql(f"UPDATE t SET v = '{i}' WHERE id = {i + 1}", f"INSERT INTO t VALUES ({9000 + i}, 'x', 1)")
        assert src.cdc.run_once()["tables"]["t"]["bytes_read"] > 0
        src.same("t")
    assert not list((s.warehouse / s.namespace).rglob("*.parquet"))                  # no data on this computer
    s3.upload(tmp_path, [(tmp_path / "mine.txt").write_text("x") and "mine.txt"], place)

    # Every file there is one the table uses: replaced ones were deleted.
    used = maintenance._referenced(table(src)) | iceberg_metadata_refs(table(src))
    assert {f"{place}/{n}" for n in s3.files(place)} == used | {f"{place}/mine.txt"}

    facts = health.gather(table(src), name="t")
    rewrite = maintenance.Action("rewrite", "", "", {"target_file_size": 32 * 1024**2})
    clean = [maintenance.Action("expire", "", "", {"retention_s": 0}), maintenance.Action("remove_orphans", "", "")]
    done = maintenance.apply(s, "t", [rewrite, *clean], retention_s=0)
    assert done.verified and done.after["files"] < len(facts.data_files)
    src.sql("DELETE FROM t WHERE id = 1")
    src.check("t")
    assert versions.read(s, "t", kept.tables["t"].version, limit=9999).num_rows == 5000

    duck = DuckDBEngine(s)
    copy = details.list_copies(s, "t", duck)[0]
    assert copy.ready and copy.path == place and copy.bytes > 0 and details.download(duck, copy)[:4] == b"PAR1"
    assert next(r for r in disk_use.report(s, "t") if r["format"] == "iceberg")["rows"] == 5003
    clickhouse = ClickHouseEngine(s)
    assert clickhouse.problems == {} and runner.missing_copies(
        {"clickhouse": clickhouse}, "SELECT * FROM t", ["clickhouse:iceberg"]) == {"clickhouse:iceberg": s3_copies.ONLY_DUCKDB}

    other = s.__class__(**{**s.__dict__, "home": tmp_path / "p2", "warehouse": tmp_path / "p2" / "warehouse"})
    with pytest.raises(ValueError, match="already has files"):
        destination.check_unused(other, folder, ["t"])
    with pytest.raises(ValueError, match="managed by pg2lake"):
        destination.resolve_folder(s, f"{place}/data")
    src.cdc.drop()
    src.cdc.init(["t"], folder=str(tmp_path / "back"), replace=True)                 # back to this computer
    src.check("t")
    assert list(s3.files(place)) == ["mine.txt"]                                     # someone else's file stays


def test_a_lost_connection_loses_nothing(src, folder, monkeypatch):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=folder, every_s=0.5)
    src.sql("UPDATE t SET v = 'x' WHERE id = 1")
    plug_in = unplug(monkeypatch)
    results = []
    loop = threading.Thread(target=src.cdc.start, args=(results.append,))
    loop.start()
    deadline = time.monotonic() + 60
    while not results and time.monotonic() < deadline:
        time.sleep(0.1)
    assert isinstance(results[0], S3Unavailable) and "doesn't answer" in str(results[0])
    now = src.cdc.status()
    assert now["last_error"]["message"] == str(results[0]) and now["held_bytes"] > 0
    assert now["position"] != now["server_position"]                                 # Postgres still keeps the change
    src.sql("DELETE FROM t WHERE id = 2")
    plug_in()
    while not isinstance(results[-1], dict) and time.monotonic() < deadline:         # it goes on by itself
        time.sleep(0.1)
    src.cdc.stop()
    loop.join(30)
    assert isinstance(results[-1], dict) and src.cdc.status()["last_error"] is None
    src.check("t")


@pytest.mark.parametrize("call", range(1, 30))
def test_a_connection_lost_at_any_point_of_a_run(src, folder, monkeypatch, call):  # noqa: F811
    """The S3 client fails from its nth use on: reading, writing data, metadata, or deleting old files. A run like
    this one uses it 29 times."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=folder, retention_s=0)
    src.sql("UPDATE t SET v = 'x' WHERE id = 1", "DELETE FROM t WHERE id = 2", "INSERT INTO t VALUES (6000, 'new', 1)")
    real, used = s3.filesystem, []

    def filesystem(place):
        used.append(place)
        if len(used) >= call:
            raise OSError("When doing it: AWS Error NETWORK_CONNECTION during PutObject operation: gone")
        return real(place)

    with monkeypatch.context() as m:
        m.setattr(s3, "filesystem", filesystem)
        try:
            src.cdc.run_once()
        except S3Unavailable:
            assert src.cdc.status()["last_error"]
        except Exception as e:
            pytest.fail(f"not explained: {type(e).__name__}: {e}")
    src.check("t")
    assert src.con.execute("SELECT count(*) FROM t").fetchone()[0] == 5000


def test_an_ended_login_is_explained_and_can_be_renewed(src, folder, monkeypatch):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=folder)
    src.sql("UPDATE t SET v = 'x' WHERE id = 1")
    secret = os.environ["AWS_SECRET_ACCESS_KEY"]
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "another-secret")
    with pytest.raises(S3Unavailable) as e:
        src.cdc.run_once()
    assert "another-secret" not in str(e.value)
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", secret)
    src.check("t")


def test_replication_can_be_removed_while_s3_is_away(src, folder, monkeypatch):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=folder)
    plug_in = unplug(monkeypatch)
    src.cdc.drop()
    assert src.slots() == 0 and state.load(src.lake.settings.warehouse) is None
    plug_in()
    src.cdc.init(["t"], folder=folder, replace=True)
    src.check("t")


@pytest.mark.parametrize("step", ["upload", "copy", "register"])
def test_a_failed_first_snapshot_leaves_nothing(src, folder, monkeypatch, step):  # noqa: F811
    src.sql(SIMPLE, FILL)

    def fail(*_, **__):
        raise RuntimeError("crash")

    for killed in (False, True):                       # `killed`: nothing is cleaned up until the next attempt
        with monkeypatch.context() as m:
            if step == "register":
                m.setattr(iceberg, "register_table", fail)
            else:
                m.setattr(s3, step, fail)
            if killed:
                m.setattr(iceberg, "clear_staging", lambda *_: None)
                m.setattr(state, "delete", lambda *_: None)
            with pytest.raises(RuntimeError, match="crash"):
                src.cdc.init(["t"], folder=folder)
        if not killed:
            assert s3.files(folder) == {} and src.slots() == 0
    src.cdc.init(["t"], folder=folder)
    src.check("t")
    assert not [n for n in s3.files(folder) if "cdc-snapshot" in n]


@pytest.mark.parametrize("again", [False, True])
@pytest.mark.parametrize("call", [*range(2, 40, 6), *range(40, 64, 2)])
def test_s3_lost_at_any_point_of_a_copy(src, folder, monkeypatch, call, again):  # noqa: F811
    """S3 fails from its nth use on, also while cleaning up, in a first copy or a new one of all tables. When it is back, trying again
    works, and leaves no temporary files or marks."""
    src.sql(SIMPLE, FILL, "CREATE TABLE u (id int PRIMARY KEY)", "INSERT INTO u VALUES (1)")
    if again:
        src.cdc.init(["t", "u"], folder=folder)
    copy = src.cdc.start_over if again else lambda: src.cdc.init(["t", "u"], folder=folder, replace=True)
    real, used = s3.filesystem, []

    def filesystem(place):
        """Away from the nth use on."""
        used.append(place)
        if len(used) >= call:
            raise OSError("When doing it: AWS Error NETWORK_CONNECTION during PutObject operation: gone")
        return real(place)

    with monkeypatch.context() as m:
        m.setattr(s3, "filesystem", filesystem)
        with contextlib.suppress(S3Unavailable):
            copy()
    if not again and (p := state.load(src.lake.settings.warehouse)) and p.state == "replicating":
        src.cdc.drop()
    copy()
    src.check("t", "u")
    assert src.slots() == 1 and not [n for n in s3.files(folder) if "cdc-snapshot" in n or "unfinished" in n]


def test_a_bad_bucket_changes_nothing_in_postgres(src, folder):  # noqa: F811
    src.sql(SIMPLE)
    with pytest.raises(CDCError, match="bucket doesn't exist"):
        src.cdc.init(["t"], folder="s3://pg2lake-no-such-bucket/x")
    with pytest.raises(CDCError, match="give the folder as s3://"):
        src.cdc.init(["t"], destination="s3")
    assert src.slots() == 0 and state.load(src.lake.settings.warehouse) is None


def test_setting_it_up_in_the_interface(src, folder, monkeypatch):  # noqa: F811
    src.sql(SIMPLE, FILL)
    s = src.lake.settings
    at = click(app(s), "Set up replication")
    at.multiselect[0].select("t").run()
    click(at, "Next"), click(at, "Next")
    at.radio[0].set_value("s3").run()
    following = lambda: next(b for b in at.button if b.label == "Next")  # noqa: E731
    assert following().disabled
    at.text_input[0].input("s3://pg2lake-no-such-bucket/x").run()
    assert "bucket doesn't exist" in at.error[0].value and following().disabled
    at.text_input[0].input(folder).run()
    assert not at.error and not following().disabled
    click(at, "Next")
    assert at.selectbox[0].value == "5m" and at.text_input[1].value == "32MB"
    click(at, "Next")
    next(c for c in at.checkbox if c.label.startswith("Start")).uncheck().run()
    click(at, "Take the first snapshot")
    assert not at.error and not at.exception and state.load(s.warehouse).folder == folder
    src.check("t")


PAGES = ("tables", "convert", "verify", "replication", "snapshots", "changes", "history", "query", "benchmark",
         "storage", "doctor")


@pytest.fixture
def in_both_places(src, folder):  # noqa: F811
    """Table t: replicated to S3, Parquet in S3, and replicated on this computer. Returns its settings."""
    import streamlit as st

    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=folder)
    src.lake.cdc("local").init(["t"])
    src.lake.convert("t", "parquet", folder=folder)
    src.lake.close()
    st.cache_resource.clear(), st.cache_data.clear()
    return src.lake.settings


def test_no_page_uses_s3_before_it_is_asked_to(in_both_places, monkeypatch):
    used = []
    for name in ("_keys", "filesystem", "attach"):
        real = getattr(s3, name)
        monkeypatch.setattr(s3, name, lambda *a, real=real, name=name, **k: used.append(name) or real(*a, **k))
    at = open_page(in_both_places, "tables")
    for path in PAGES:
        go_to(at, path)
        assert not at.exception and not at.error, path
        assert used == [], path
    go_to(at, "doctor")
    next(b for b in at.selectbox if b.label == "Iceberg table").select_index(1).run()      # the one on this computer comes first
    assert used == []
    at.toggle[0].set_value(True).run()
    assert used and not at.error and not at.exception


def test_a_replication_on_this_computer_goes_on_while_s3_is_away(src, folder, monkeypatch):  # noqa: F811
    """The same table in two places: only the copy in S3 waits, and S3 isn't asked for the other one."""
    src.sql(SIMPLE, FILL)
    local = src.lake.cdc("local")
    src.cdc.init(["t"], folder=folder)
    local.init(["t"])
    replug = unplug(monkeypatch)
    src.sql("UPDATE t SET v = 'x' WHERE id = 1")
    with pytest.raises(S3Unavailable):
        src.cdc.run_once()
    assert local.run_once()["tables"]["t"]["changes"] == 1
    checked = src.lake.verify("t", targets=["iceberg@local"])
    assert [(r["target"], r["status"]) for r in checked] == [("Iceberg (local)", "matched")]
    assert {r["target"]: r["status"] for r in src.lake.verify("t")} == {
        "Iceberg (Parquet)": "failed", "Iceberg (local)": "matched"}
    assert {r["name"]: r["status"] for r in src.lake.replications()} == {"main": "last run failed", "local": "not running"}
    replug()
    assert src.cdc.run_once()["tables"]["t"]["changes"] == 1
    assert [r["status"] for r in src.lake.verify("t")] == ["matched"] * 2


def results(settings):
    """{key: status} of the newest result of every copy of t that was checked."""
    found = checks.newest(settings, "t", ["iceberg@local", "parquet", "iceberg"])
    return {key: r.status for key, r in found.items() if r}


def test_choosing_what_to_verify(in_both_places, monkeypatch, press):  # noqa: F811
    s = in_both_places
    plug_in = unplug(monkeypatch)
    at = open_page(s, "verify")
    press(at)
    copies = next(m for m in at.multiselect if m.label == "Copies to check")
    assert copies.value == ["iceberg@local"] and sum("s3://" in o for o in copies.options) == 2          # S3 only if chosen
    click(at, "Check now")
    assert not at.error and not at.exception
    assert results(s) == {"iceberg@local": "matched"}
    copies = next(m for m in at.multiselect if m.label == "Copies to check")
    copies.set_value(["iceberg@local", "parquet", "iceberg"]).run()
    click(at, "Check now")
    assert results(s) == {"iceberg@local": "matched", "parquet": "failed", "iceberg": "failed"}
    plug_in()
    click(at, "Check now")
    assert set(results(s).values()) == {"matched"} and len(results(s)) == 3
