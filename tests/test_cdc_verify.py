"""verify on a replicated table: both sides are read at one moment, so a difference is always a real one."""

import os
import shutil
import threading
import time
from pathlib import Path

import psycopg
import pytest
from test_app_cdc import click
from test_app_history import open_page
from test_cdc_postgres import FILL, S3, SIMPLE, URL, pytestmark, src  # noqa: F401  (src is a fixture)

import pg2lake
from pg2lake.cdc import CDC, CDCError, iceberg, moment, state
from pg2lake.sources.postgres import replication as postgres
from pg2lake.cli.main import main
from pg2lake.connection.config import LOCAL_SPARK, spark_url
from pg2lake.copies import lakehouse
from pg2lake.query import runner
from pg2lake.query.engines import spark_mounts, spark_reachable

ENGINES = ["duckdb"] if S3 else ["duckdb", "clickhouse"]


def statuses(results):
    return {r["status"] for r in results}


def no_slot_left(src):  # noqa: F811
    """Postgres removes a temporary slot when it notices that the connection is gone, a moment later."""
    end = time.monotonic() + 5
    while (left := src.con.execute("SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE %s",
                                   (f"pg2lake_verify_{os.getpid()}_%",)).fetchone()[0]) and time.monotonic() < end:
        time.sleep(0.05)
    return left == 0


@pytest.fixture
def writer(src):  # noqa: F811
    """Starts a thread that changes the tables without pause; the count of its transactions is in the list it returns."""
    stop, threads, errors = threading.Event(), [], []

    def start(*statements):
        done = [0]

        def work():
            try:
                with psycopg.connect(URL, autocommit=True) as con:
                    con.execute(f"SET search_path = {src.schema}")
                    while not stop.is_set():
                        done[0] += 1
                        with con.transaction():
                            for s in statements:
                                con.execute(s.format(i=done[0]))
            except Exception as e:
                errors.append(e)
        threads.append(threading.Thread(target=work))
        threads[-1].start()
        return done
    yield start
    stop.set()
    for t in threads:
        t.join()
    assert not errors


def test_no_false_difference_while_the_application_writes(src, writer):  # noqa: F811
    src.sql(SIMPLE, FILL, "CREATE TABLE log (what text, n int)", "INSERT INTO log SELECT 'x', i % 50 FROM generate_series(1, 2000) i")
    src.cdc.init(["t", "log"])
    done = writer("UPDATE t SET n = n + 1, v = 'w{i}' WHERE id % 500 = {i} % 500", "INSERT INTO t VALUES (100000 + {i}, 'new', 1)",
                  "DELETE FROM t WHERE id = 100000 + {i} - 20", "INSERT INTO log VALUES ('y', {i} % 7)",
                  "DELETE FROM log WHERE ctid = (SELECT ctid FROM log LIMIT 1)")
    for _ in range(4):
        before = done[0]
        results = src.lake.verify(engines=ENGINES)
        assert statuses(results) == {"matched"} and len(results) == 2 * len(ENGINES), results
        assert done[0] > before                                 # the application wasn't held up
        assert all(r["position"] and r["version"] and r["position"] in r["detail"] for r in results)
    assert not state.being_read(src.lake.settings.warehouse)


def test_replication_goes_on_during_the_check(src, monkeypatch):  # noqa: F811
    """Runs that commit, and would delete replaced files at once, must not disturb the version being read."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], retention_s=0)
    src.sql("DELETE FROM t WHERE id % 3 = 0")
    check, other = runner._verify, pg2lake.connect(URL, schema=src.schema, home=src.lake.settings.home)

    def with_runs(*args):
        for i in range(3):
            src.sql(f"UPDATE t SET v = 'later {i}'", "DELETE FROM t WHERE id = (SELECT min(id) FROM t)")
            assert other.cdc().run_once()["tables"]["t"]
        return check(*args)
    with monkeypatch.context() as m:
        m.setattr(runner, "_verify", with_runs)
        results = src.lake.verify("t", engines=ENGINES)
    assert statuses(results) == {"matched"}, results
    other.close()
    assert statuses(src.lake.verify("t", engines=ENGINES)) == {"matched"}


@pytest.mark.parametrize("keyed", [True, False])
def test_a_lost_change_is_found(src, writer, keyed):  # noqa: F811
    src.sql(SIMPLE if keyed else SIMPLE.replace("PRIMARY KEY", ""), FILL, "CREATE TABLE other (id int PRIMARY KEY)")
    src.cdc.init(["t", "other"])
    src.sql("DELETE FROM t WHERE id = 7")
    warehouse = src.lake.settings.warehouse
    with postgres.connect(src.lake.settings) as conn:           # replication moves on without the change
        p = state.load(warehouse)
        p.position = postgres.current_position(conn)[0]
        state.save(warehouse, p)
        postgres.confirm(conn, p.slot, p.position)
    writer("INSERT INTO other VALUES ({i})")
    found = {r["table"]: r for r in src.lake.verify()}
    assert found["t"]["status"] == "different" and not found["t"]["ok"]
    assert found["other"]["status"] == "matched"


@pytest.mark.parametrize("where", ["before", "after"])
def test_after_a_crash_around_the_commit(src, monkeypatch, where):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    src.sql("UPDATE t SET v = 'x' WHERE id < 100", "DELETE FROM t WHERE id > 4000", "INSERT INTO t VALUES (9000, 'y', 1)")
    apply = CDC._apply_batch

    def crash(*args, **kwargs):
        if where == "after":
            apply(*args, **kwargs)
        raise KeyboardInterrupt
    with monkeypatch.context() as m:
        m.setattr(CDC, "_apply_batch", crash)
        with pytest.raises(KeyboardInterrupt):
            src.cdc.run_once()
    assert statuses(src.lake.verify("t")) == {"matched"}


def test_an_open_transaction_makes_it_wait(src, capsys):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    with psycopg.connect(URL) as con:
        con.execute(f"UPDATE {src.schema}.t SET v = 'open' WHERE id = 1")
        start = time.monotonic()
        result = src.lake.verify("t", timeout_s=1)[0]
        assert time.monotonic() - start < 6
        assert (result["status"], result["ok"]) == ("waiting", False) and "transaction" in result["detail"]
        assert no_slot_left(src)
        with pytest.raises(SystemExit) as end:
            main(["verify", "t", "--timeout", "1s", "--engines", "duckdb", "--url", URL, "--schema", src.schema,
                  "--home", str(src.lake.settings.home)])
        assert end.value.code == 3 and "…" in capsys.readouterr().out
        threading.Timer(1, con.commit).start()
        assert statuses(src.lake.verify("t", timeout_s=30)) == {"matched"}
    assert src.cdc.status()["last_error"] is None


def test_another_process_holding_the_lock_makes_it_wait(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    with state.lock(src.lake.settings.warehouse):
        assert statuses(src.lake.verify("t", timeout_s=1)) == {"waiting"}
    assert statuses(src.lake.verify("t", timeout_s=30)) == {"matched"}


def test_a_long_backlog_stops_at_the_limit_and_continues(src, monkeypatch):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    for i in range(6):
        src.sql(f"UPDATE t SET v = '{i}' WHERE id <= 60")
    before, apply = iceberg.position(src.lake.settings, "t"), CDC._apply_batch
    with monkeypatch.context() as m:
        m.setattr(postgres.read_round, "__defaults__", (50,))
        m.setattr(CDC, "_apply_batch", lambda *a, **k: (apply(*a, **k), time.sleep(2.5))[0])
        assert statuses(src.lake.verify("t", timeout_s=2)) == {"waiting"}
    assert iceberg.position(src.lake.settings, "t") > before    # what was applied stays
    assert statuses(src.lake.verify("t")) == {"matched"}


def test_a_changed_table_fails_with_the_reason(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    src.sql("ALTER TABLE t ADD COLUMN extra int DEFAULT 5")
    result = src.lake.verify("t")[0]
    assert result["status"] == "failed" and "extra" in result["detail"]


def test_the_table_cannot_be_emptied_under_the_check(src, monkeypatch):  # noqa: F811
    """A TRUNCATE waits for the check: an older snapshot would see an empty table."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    check, thread = runner._verify, []

    def with_truncate(*args):
        def work():
            with psycopg.connect(URL, autocommit=True) as con:
                con.execute(f"TRUNCATE {src.schema}.t")
        thread.append(threading.Thread(target=work))
        thread[0].start()
        time.sleep(1)
        assert thread[0].is_alive()
        return check(*args)
    with monkeypatch.context() as m:
        m.setattr(runner, "_verify", with_truncate)
        result = src.lake.verify("t")[0]
    thread[0].join()
    # Readers queue behind the TRUNCATE, so the check may give up, but it must never report a difference.
    assert result["status"] in ("matched", "failed"), result
    assert src.lake.verify("t")[0]["status"] == "matched"
    assert src.con.execute("SELECT count(*) FROM t").fetchone()[0] == 0


def test_a_lost_snapshot_fails_instead_of_reading_live_data(src, monkeypatch):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    check = runner._verify
    name = f"pg2lake-test-{os.getpid()}"
    monkeypatch.setenv("PGAPPNAME", name)               # other tests may be using the same server

    def without_snapshot(*args):
        src.sql("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE state = 'idle in transaction' "
                "AND query LIKE 'SET LOCAL statement_timeout%' AND backend_xmin IS NOT NULL "
                f"AND application_name = '{name}'")
        return check(*args)
    monkeypatch.setattr(runner, "_verify", without_snapshot)
    assert statuses(src.lake.verify("t")) == {"failed"}


def test_no_free_slot_is_explained(src, monkeypatch):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    execute = psycopg.Connection.execute

    def full(self, query, *args, **kwargs):
        if "TEMPORARY LOGICAL" in str(query):
            raise psycopg.errors.ConfigurationLimitExceeded("all replication slots are in use")
        return execute(self, query, *args, **kwargs)
    monkeypatch.setattr(psycopg.Connection, "execute", full)
    result = src.lake.verify("t")[0]
    assert result["status"] == "failed" and "max_replication_slots" in result["detail"]


def test_an_open_lake_sees_what_another_process_did(src):  # noqa: F811
    """Its engines kept showing the version they were opened with, so query returned old rows and verify a false difference."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    count = lambda: src.lake.sql("SELECT count(*) AS n FROM t", target="iceberg")[0]["n"]  # noqa: E731
    assert count() == 5000
    src.sql("DELETE FROM t WHERE id <= 10")
    with pg2lake.connect(URL, schema=src.schema, home=src.lake.settings.home) as other:
        other.cdc().run_once()
    assert count() == 4990
    assert statuses(src.lake.verify("t", engines=ENGINES)) == {"matched"}


def test_only_replicated_tables_are_brought_up_to_date(src, monkeypatch):  # noqa: F811
    src.sql(SIMPLE, FILL, "CREATE TABLE once (id int PRIMARY KEY)", "INSERT INTO once VALUES (1)")
    src.cdc.init(["t"])
    src.lake.convert("once", formats="parquet")
    monkeypatch.setattr(moment, "same_moment", lambda *a: pytest.fail("not replicated"))
    result = src.lake.verify("once")[0]
    assert (result["status"], result["position"], result["version"]) == ("matched", "", None)


def test_clean_up_waits_for_readers(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    warehouse = src.lake.settings.warehouse
    with state.reading(warehouse), state.reading(warehouse):
        assert state.being_read(warehouse)
    assert not state.being_read(warehouse)
    assert lakehouse.versions(src.lake.settings)
    assert issubclass(moment.NotReady, CDCError)


def test_the_page_checks_a_table_that_is_changing(src, writer, press):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    src.lake.convert("t", formats="parquet")
    src.sql("DELETE FROM t WHERE id = 1")
    at = open_page(src.lake.settings, "verify")
    assert at.dataframe[0].value["result"].tolist() == ["not checked"]
    press(at)
    writer("UPDATE t SET v = 'p{i}' WHERE id = 2 + {i} % 100")
    at.multiselect[0].set_value(["iceberg", "parquet"]).run()        # with its files in S3, it isn't chosen by itself
    click(at, "Check now")
    now = at.dataframe[0].value.set_index("copy")
    assert now["result"][[c for c in now.index if c.startswith("Iceberg")]].eq("✓ identical").all()
    assert now["result"]["Parquet"] == "↻ source changed"                # made once, and out of date since
    assert any("First in the source" in c.value for c in at.code)
    assert next(m.value for m in at.metric if m.label == "Log position") == src.lake.checks("t")[0]["position"]
    press(at)                                                   # the check itself, from the list below
    assert len(at.dataframe[0].value) == len(now)
    click(at, "All checks")
    click(at, "All tables")
    assert at.dataframe[0].value["result"].tolist() == ["↻ source changed"]


@pytest.fixture
def spark_home():
    """A folder that the Spark container can see (test_spark.py)."""
    home = Path(__file__).resolve().parent.parent / "out" / f"pg2lake-test-verify-{os.getpid()}"
    mounts = spark_mounts() if spark_url() == LOCAL_SPARK else None
    if S3 or not spark_reachable() or (mounts is not None and not any(home.is_relative_to(m) for m in mounts)):
        pytest.skip("Spark isn't running, or can't see this folder (docker compose up -d spark)")
    yield home
    shutil.rmtree(home, ignore_errors=True)


def test_spark_reads_the_same_version(src, writer, spark_home):  # noqa: F811
    src.sql(SIMPLE, FILL)
    with pg2lake.connect(URL, schema=src.schema, home=spark_home) as lake:
        lake.cdc().init(["t"]), lake.cdc("backup").init(["t"])
        try:
            writer("UPDATE t SET v = 's{i}', n = n + 1 WHERE id = 2 + {i} % 100")
            for _ in range(2):
                results = lake.verify("t", engines=["duckdb", "spark"])
                assert len(results) == 4 and statuses(results) == {"matched"}, results
        finally:
            lake.cdc().drop(), lake.cdc("backup").drop()
