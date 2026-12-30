"""Going on after the computer restarted or pg2lake crashed, with real servers and real processes that are really ended."""

import os
import signal
import time

import pytest
from test_cdc_postgres import FILL, SIMPLE, URL, src  # noqa: F401  (src is a fixture)

from pg2lake.cdc import CDC, background, recovery, state
from pg2lake.cdc.recovery import FAILED, LOST, RUNNING
from pg2lake.copies.lakehouse import get_catalog

needs_postgres = pytest.mark.skipif(not URL, reason="set PG2LAKE_TEST_CDC_PG to a disposable Postgres with wal_level=logical")
SHUT_DOWN, KILLED = signal.SIGTERM, signal.SIGKILL


def until(condition, seconds=30):
    """Wait for something that takes a moment."""
    ends = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < ends, "it didn't happen"
        time.sleep(0.05)


@pytest.fixture
def processes(monkeypatch):
    """The background processes that were started, the newest last. None is left behind."""
    started, launch = [], background._launch

    def remember(*args, **kwargs):
        """The real one."""
        started.append(launch(*args, **kwargs))
        return started[-1]

    monkeypatch.setattr(background, "_launch", remember)
    yield started
    for process in started:
        process.kill()
        process.wait()


def end(process, how, settings):
    """End a process like a computer that shuts down, or that loses its power."""
    until(lambda: state.load(settings.warehouse).last_run is not None)
    os.kill(process.pid, how)
    process.wait(30)
    assert not state.runner_active(settings.warehouse)


def goes_on(settings, change, arrived):
    """Interrupted now; changed meanwhile; recovered; and the change arrives."""
    assert [r.name for r in recovery.interrupted(settings)] == ["main"]
    change()
    outcome = recovery.recover(settings)
    assert (outcome.state, outcome.message, outcome.s3) == (RUNNING, "", "")
    assert recovery.interrupted(settings) == []
    until(arrived)


@needs_postgres
@pytest.mark.parametrize("how", [SHUT_DOWN, KILLED])
def test_postgres_goes_on(src, processes, how):  # noqa: F811
    """And one that the user stops isn't listed."""
    settings = src.lake.settings
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], every_s=0.3)
    assert recovery.interrupted(settings) == []                      # never started
    background.start(settings)
    assert recovery.interrupted(settings) == []                      # running
    end(processes[-1], how, settings)
    goes_on(settings, lambda: src.sql("DELETE FROM t WHERE id = 1"),
            lambda: 1 not in get_catalog(settings).load_table((src.schema, "t")).scan().to_arrow()["id"].to_pylist())
    src.same("t")
    assert background.stop(settings) and recovery.interrupted(settings) == []


@needs_postgres
def test_postgres_lost_its_slot(src, processes):  # noqa: F811
    """It says so, starts nothing, and stays on the list until replication is removed."""
    settings = src.lake.settings
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], every_s=0.3)
    background.start(settings)
    end(processes[-1], KILLED, settings)
    until(lambda: src.con.execute("SELECT NOT active FROM pg_replication_slots WHERE slot_name = %s",
                                  [state.load(settings.warehouse).slot]).fetchone()[0])
    src.sql(f"SELECT pg_drop_replication_slot('{state.load(settings.warehouse).slot}')")
    outcome = recovery.recover(settings)
    assert outcome.state == LOST and "changes were lost" in outcome.message and len(processes) == 1
    assert len(recovery.interrupted(settings)) == 1
    src.cdc.drop()
    assert recovery.interrupted(settings) == [] and recovery.recover(settings).state == FAILED


@needs_postgres
def test_an_error_is_not_an_interruption(src, processes):  # noqa: F811
    """An error that needs a person ends it, and is shown where it always is."""
    settings = src.lake.settings
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], every_s=0.3)
    background.start(settings)
    until(lambda: state.load(settings.warehouse).last_run is not None)
    src.sql("ALTER TABLE t ADD COLUMN more int", "INSERT INTO t (id) VALUES (999999)")
    processes[-1].wait(30)
    assert not state.interrupted(settings.warehouse) and state.load(settings.warehouse).last_error


# ---------------------------------------------------------------- MySQL

@pytest.fixture
def shop(tmp_path):
    """A MySQL database that is being replicated."""
    pytest.importorskip("pymysql")
    first_copy = pytest.importorskip("test_mysql_first_copy")
    if not first_copy.URL:
        pytest.skip("set PG2LAKE_TEST_MYSQL to a disposable MySQL server")
    with first_copy.database("REPEATABLE-READ", tmp_path) as cursor:
        cursor.copied = lambda table: first_copy.copied(cursor.settings, table)
        CDC(cursor.settings).init(["orders"], every_s=0.3)
        yield cursor


@pytest.mark.parametrize("how", [SHUT_DOWN, KILLED])
def test_mysql_goes_on(shop, processes, how):
    """MySQL began new log files meanwhile, but still has the old ones."""
    background.start(shop.settings)
    end(processes[-1], how, shop.settings)

    def change():
        """While nothing runs."""
        shop.execute("INSERT INTO orders VALUES (1, 1)")
        shop.execute("FLUSH BINARY LOGS")
        shop.execute("INSERT INTO orders VALUES (2, 2)")

    goes_on(shop.settings, change, lambda: {(1, 1), (2, 2)} <= set(shop.copied("orders")))
    assert background.stop(shop.settings, 30) and recovery.interrupted(shop.settings) == []


def test_mysql_deleted_its_log(shop, processes):
    """Found before anything is started, and nothing is copied again."""
    background.start(shop.settings)
    end(processes[-1], KILLED, shop.settings)
    before = shop.copied("orders")
    shop.execute("INSERT INTO orders VALUES (1, 1)")
    shop.execute("FLUSH BINARY LOGS")
    time.sleep(1.1)
    shop.execute("PURGE BINARY LOGS BEFORE NOW()")
    for _ in range(2):
        outcome = recovery.recover(shop.settings)
        assert outcome.state == LOST and "Changes are missing" in outcome.message
    assert len(processes) == 1 and shop.copied("orders") == before
    assert len(recovery.interrupted(shop.settings)) == 1


def test_mysql_refuses_the_password(shop, processes):
    """The password isn't repeated, and it can be tried again."""
    from dataclasses import replace

    from pg2lake.connection.config import build_dsn

    background.start(shop.settings)
    end(processes[-1], KILLED, shop.settings)
    dsn = build_dsn(shop.settings.dsn, "wrong-secret", "mysql")
    outcome = recovery.recover(replace(shop.settings, dsn=dsn))
    assert outcome.state == FAILED and "wrong-secret" not in outcome.message
    assert len(recovery.interrupted(shop.settings)) == 1 and recovery.recover(shop.settings).state == RUNNING


def test_s3_can_not_be_used(monkeypatch, tmp_path):
    """The schedule runs, and the user hears why nothing arrives."""
    from pg2lake.connection.config import make_settings
    from pg2lake.storage import s3

    def refused(place):
        """An expired login."""
        raise s3.S3Error("S3: the login has expired")

    monkeypatch.setattr(s3, "exists", refused)
    for kind, kept in (("postgres", "Postgres keeps its log"), ("mysql", "Changes are saved on this computer")):
        said = recovery._s3_trouble(make_settings(f"{kind if kind == 'mysql' else 'postgresql'}://me@localhost:1/x", schema="x", home=tmp_path, kind=kind), "s3://b/f")
        assert "the login has expired" in said and kept in said


@pytest.mark.skipif(not os.environ.get("PG2LAKE_TEST_S3"), reason="set PG2LAKE_TEST_S3 to a disposable S3 server")
def test_a_real_s3_login_that_is_refused(monkeypatch, tmp_path):
    """One question to S3 is enough to find it, and nothing is said when the login is right."""
    from s3_server import s3_folder

    from pg2lake.connection.config import make_settings

    folder, settings = s3_folder(monkeypatch), make_settings("postgresql://me@localhost:1/x", home=tmp_path)
    assert recovery._s3_trouble(settings, folder) == ""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "wrong"), monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "wrong")          # one alone is ignored
    assert "Postgres keeps its log" in recovery._s3_trouble(settings, folder)
