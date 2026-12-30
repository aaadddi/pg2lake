"""verify on a table replicated from MySQL: both sides are read at one moment, so a difference is always a real one. Like
test_cdc_verify.py for Postgres. Needs a disposable MySQL, see test_mysql_first_copy.py."""

import threading
import time

import pytest

pymysql = pytest.importorskip("pymysql")
pytest.importorskip("pymysqlreplication")

from s3_server import URL as S3_URL  # noqa: E402
from s3_server import s3_folder  # noqa: E402
from test_app_cdc import click  # noqa: E402
from test_app_history import open_page  # noqa: E402
from test_mysql_first_copy import DB, TABLES, Writers, connection, database, needs_mysql  # noqa: E402

from pg2lake.api import Lake  # noqa: E402
from pg2lake.cdc import CDC, state  # noqa: E402
from pg2lake.cli.main import main  # noqa: E402
from pg2lake.connection.config import to_environment  # noqa: E402
from pg2lake.query import runner  # noqa: E402
from pg2lake.sources.mysql import log  # noqa: E402
from pg2lake.sources.mysql import replication as checks  # noqa: E402

pytestmark = [needs_mysql, pytest.mark.filterwarnings("ignore::DeprecationWarning")]
ENGINES = ["duckdb", "clickhouse"]
# Without a pause, the application writes faster than a small computer reads the log. Each check then has more to catch up on than the
# one before, until it can't in its time.
PAUSE_S = 0.02


@pytest.fixture(params=["REPEATABLE-READ", "READ-COMMITTED"])
def db(request, tmp_path):
    """The test database, with its replication and the Python interface."""
    with database(request.param, tmp_path) as cursor:
        cursor.cdc, cursor.lake = CDC(cursor.settings), Lake(cursor.settings)
        yield cursor
        cursor.lake.close()


def use_in_cli(db, monkeypatch):
    """Let the command line use the test database."""
    for name, value in (to_environment(db.settings) | {"PG2LAKE_HOME": str(db.home)}).items():
        monkeypatch.setenv(name, value)


def statuses(results):
    """What the checks ended with."""
    return {r["status"] for r in results}


def test_no_false_difference_while_the_application_writes(db):
    db.cdc.init(TABLES)
    with Writers(pause_s=PAUSE_S) as writers:
        for _ in range(3):
            before = sum(writers.done)
            results = db.lake.verify(engines=ENGINES)
            assert statuses(results) == {"matched"} and len(results) == len(TABLES) * len(ENGINES), results
            assert sum(writers.done) > before + 20                       # the application wasn't held up
            assert all(r["position"] and r["version"] and r["position"] in r["detail"] for r in results)
    assert statuses(db.lake.verify()) == {"matched"}
    db.execute("SELECT count(*) FROM information_schema.processlist WHERE db = %s", [DB])
    assert db.fetchone()[0] == 1                                         # nothing stays open


def test_replication_goes_on_during_the_check(db, monkeypatch):
    """Runs that commit, and would delete replaced files at once, must not disturb the version being read."""
    db.cdc.init(["orders"], retention_s=0)
    db.execute("DELETE FROM orders WHERE id % 3 = 0")
    check = runner._verify

    def with_runs(*args):
        for i in range(3):
            db.execute("UPDATE orders SET v = %s", [1000 + i])
            assert CDC(db.settings).run_once()["tables"]["orders"]
        return check(*args)
    with monkeypatch.context() as m:
        m.setattr(runner, "_verify", with_runs)
        assert statuses(db.lake.verify("orders", engines=ENGINES)) == {"matched"}
    assert statuses(db.lake.verify("orders", engines=ENGINES)) == {"matched"}


@pytest.mark.parametrize("table", ["orders", "no key"])
def test_a_change_that_was_not_logged_is_found(db, table):
    """With sql_log_bin = 0 a session hides its changes from the log. Only this check finds them."""
    db.cdc.init([table])
    other = connection()
    with other.cursor() as cursor:
        # The server shouldn't remember this session's statements: the setup check would report them in other tests.
        cursor.execute("UPDATE performance_schema.threads SET instrumented = 'NO' WHERE processlist_id = CONNECTION_ID()")
        cursor.execute("SET sql_log_bin = 0")
        cursor.execute(f"UPDATE `{table}` SET v = 777 WHERE id = -5")
    other.close()
    with Writers(pause_s=PAUSE_S):
        results = db.lake.verify(table, engines=ENGINES)
    assert statuses(results) == {"different"}, results
    assert all("1 source rows are not in the copy, 1 copy rows are not in the source" in r["detail"] and "(-5, 777)" in r["detail"]
               and "(-5, 5)" in r["detail"] for r in results)


def test_an_open_transaction_makes_it_wait(db, capsys, monkeypatch):
    """The lock can't be had until it ends. Meanwhile others can go on writing."""
    db.cdc.init(["orders"])
    held = connection()
    held.begin()
    held.cursor().execute("UPDATE orders SET v = 0 WHERE id = -1")
    slowest, stop = [0.0], threading.Event()

    def write():
        """Another session of the application."""
        with connection() as other, other.cursor() as cursor:
            while not stop.is_set():
                began = time.monotonic()
                cursor.execute("UPDATE orders SET v = v + 1 WHERE id = -2")
                slowest[0] = max(slowest[0], time.monotonic() - began)
    thread = threading.Thread(target=write)
    thread.start()
    try:
        began = time.monotonic()
        result, = db.lake.verify("orders", timeout_s=2)
        assert time.monotonic() - began < 6 and slowest[0] < 1
        assert (result["status"], result["ok"]) == ("waiting", False) and "transaction with changes to orders open" in result["detail"]
        use_in_cli(db, monkeypatch)
        with pytest.raises(SystemExit) as end:
            main(["verify", "orders", "--timeout", "1s", "--engines", "duckdb"])
        assert end.value.code == 3 and "…" in capsys.readouterr().out
        threading.Timer(1, held.commit).start()
        assert statuses(db.lake.verify("orders", timeout_s=30)) == {"matched"}
    finally:
        stop.set()
        thread.join()
        held.close()
    assert db.cdc.status()["last_error"] is None


def test_the_table_cannot_be_changed_under_the_check(db, monkeypatch):
    """TRUNCATE and ALTER TABLE wait until it is over."""
    db.cdc.init(["orders"])
    check, threads = runner._verify, []

    def with_changes(*args):
        def work():
            with connection() as other, other.cursor() as cursor:
                cursor.execute("TRUNCATE orders")
        threads.append(threading.Thread(target=work))
        threads[0].start()
        time.sleep(1)
        assert threads[0].is_alive()
        return check(*args)
    with monkeypatch.context() as m:
        m.setattr(runner, "_verify", with_changes)
        result, = db.lake.verify("orders")
    threads[0].join(10)
    assert result["status"] == "matched" and "200 rows identical" in result["detail"], result
    result, = db.lake.verify("orders")
    assert result["status"] == "matched" and "0 rows identical" in result["detail"], result


def truncate_from_elsewhere():
    """TRUNCATE in another session, which gives up after 20 seconds. Returns when it is waiting."""
    session = []

    def work():
        with connection() as other, other.cursor() as cursor:
            cursor.execute("SET SESSION lock_wait_timeout = 20")
            session.append(other.thread_id())
            try:
                cursor.execute("TRUNCATE orders")
            except pymysql.err.OperationalError:
                pass
    thread = threading.Thread(target=work)
    thread.start()
    with connection() as watcher, watcher.cursor() as cursor:
        until = time.monotonic() + 10
        while not (session and cursor.execute("SELECT 1 FROM information_schema.processlist WHERE id = %s AND info LIKE 'TRUNCATE%%' "
                                              "AND state LIKE '%%metadata lock%%'", session)):
            assert time.monotonic() < until
            time.sleep(0.02)
    return thread


def test_a_waiting_truncate_does_not_hold_up_the_check(db, monkeypatch):
    """It waits for the check, and the check must not wait behind it when it brings the copy up to date."""
    db.cdc.init(["orders"])
    catch_up, threads = CDC.catch_up, []

    def after_truncate(self, *args):
        threads.append(truncate_from_elsewhere())
        return catch_up(self, *args)
    with monkeypatch.context() as m:
        m.setattr(CDC, "catch_up", after_truncate)
        began = time.monotonic()
        result, = db.lake.verify("orders")
        assert time.monotonic() - began < 15 and result["status"] == "matched" and "200 rows identical" in result["detail"], result
    threads[0].join(30)
    assert "0 rows identical" in db.lake.verify("orders")[0]["detail"]


def test_a_truncate_between_the_lock_and_the_snapshot(db, monkeypatch):
    """It waits for the lock, the snapshot waits behind it, and the lock is only released after that. So the snapshot gives up after a
    second, whatever the time limit is, and the check begins again when the table is empty."""
    db.cdc.init(["orders"])
    send, threads = log._send, []

    def after_truncate(con, statement):
        if statement.startswith("SELECT 1") and not threads:
            threads.append(truncate_from_elsewhere())
        return send(con, statement)
    with monkeypatch.context() as m:
        m.setattr(log, "_send", after_truncate)
        began = time.monotonic()
        result, = db.lake.verify("orders")
        assert time.monotonic() - began < 10 and result["status"] == "matched" and "0 rows identical" in result["detail"], result
    threads[0].join(30)


def test_someone_who_changes_the_table_again_and_again(db, monkeypatch):
    """Then the check ends with its time limit."""
    db.cdc.init(["orders"])
    send, threads = log._send, []

    def after_truncate(con, statement):
        if statement.startswith("SELECT 1"):
            threads.append(truncate_from_elsewhere())
        return send(con, statement)
    with monkeypatch.context() as m:
        m.setattr(log, "_send", after_truncate)
        began = time.monotonic()
        result, = db.lake.verify("orders", timeout_s=4)
        assert time.monotonic() - began < 10 and result["status"] == "waiting" and len(threads) > 1, result
    for thread in threads:
        thread.join(30)
    assert statuses(db.lake.verify("orders")) == {"matched"}


def test_a_new_column_fails_with_the_reason(db):
    db.cdc.init(["orders"])
    db.execute("ALTER TABLE orders ADD extra INT")
    result, = db.lake.verify("orders")
    assert result["status"] == "failed" and "extra" in result["detail"] + str(db.cdc.status()["last_error"])


@pytest.mark.parametrize("opened_before", [True, False])
@pytest.mark.parametrize("damage", ["can't be read", "can't be opened"])
def test_an_error_with_one_copy_does_not_spoil_the_others(db, damage, opened_before):
    """An error ends the transaction that shows the source. What was read of it before still counts."""
    db.lake.convert("orders", formats="orc,parquet,vortex,avro")
    db.cdc.init(["orders"])
    if opened_before:                                                   # then its engine still offers the damaged copy
        assert statuses(db.lake.verify("orders")) == {"matched"}
    db.execute("UPDATE orders SET v = 99 WHERE id = -9")
    file, = (db.settings.home / "out" / "parquet").rglob("*.parquet")
    data = file.read_bytes()
    file.write_bytes(data[:4] + b"\xff" * 300 + data[304:] if damage == "can't be read" else bytes(len(data)))
    found = {r["target"]: r["status"] for r in (db.lake if opened_before else Lake(db.settings)).verify("orders")}
    assert found.pop(next(t for t in found if t.lower().startswith("parquet"))) == "failed", found
    assert found.pop(next(t for t in found if t.startswith("Iceberg"))) == "matched", found
    assert len(found) == 3 and set(found.values()) == {"outdated"}, found


def test_a_table_that_foreign_keys_changed(db, capsys, monkeypatch):
    """MySQL before 9.6 doesn't log that. Until the table is copied again, a difference is no surprise, and the check says why."""
    db.execute("CREATE TABLE parts (id INT PRIMARY KEY, o INT, FOREIGN KEY (o) REFERENCES orders (id) ON DELETE CASCADE)")
    db.execute("INSERT INTO parts VALUES (1, -1), (2, -2), (3, -3)")
    db.cdc.init(["orders", "parts"])
    db.execute("DELETE FROM orders WHERE id = -200")                 # no part has it: marked all the same, but nothing changed
    assert statuses(db.lake.verify("parts", engines=ENGINES)) == {"matched"}
    db.execute("DELETE FROM orders WHERE id = -1")
    results = db.lake.verify("parts", engines=ENGINES)
    if checks.logs_cascades(db.connection):
        assert statuses(results) == {"matched"} and not state.load(db.settings.warehouse).out_of_date
        return
    assert statuses(results) == {"outdated"} and list(state.load(db.settings.warehouse).out_of_date) == ["parts"]
    assert all("a row was deleted in orders" in r["detail"] and "copies it again in its next round" in r["detail"]
               and "1 copy rows are not in the source" in r["detail"] for r in results), results
    use_in_cli(db, monkeypatch)
    with pytest.raises(SystemExit) as end:
        main(["verify", "parts", "--engines", "duckdb"])
    assert end.value.code == 4 and "↻ parts" in capsys.readouterr().out
    assert db.cdc.run_once()["copied"]["parts"]
    assert statuses(db.lake.verify(["orders", "parts"], engines=ENGINES)) == {"matched"}
    db.execute("DELETE FROM orders WHERE id = -2")                   # copied again a moment ago, so not at once
    db.cdc.run_once()
    result, = db.lake.verify("parts")
    assert result["status"] == "outdated" and "at most once every 1 h" in result["detail"]


@pytest.mark.skipif(not S3_URL, reason="set PG2LAKE_TEST_S3")
def test_a_copy_in_s3(db, monkeypatch):
    """Its files are opened on the connection that shows the source."""
    db.cdc.init(["orders", "no key"], folder=s3_folder(monkeypatch))
    with Writers(pause_s=PAUSE_S):
        results = db.lake.verify()
    assert statuses(results) == {"matched"} and len(results) == 2 and all(r["location"].startswith("s3://") for r in results), results


def test_while_a_schedule_runs(db):
    """The log is saved and applied by the schedule, and by the check in between. Both must really happen."""
    db.cdc.init(TABLES, every_s=0.3)
    rounds, ended = [], []

    def schedule():
        """What `cdc run` does. An error in a thread would go unnoticed."""
        try:
            db.cdc.start(on_run=rounds.append)
        except Exception as e:
            ended.append(e)
    running = threading.Thread(target=schedule)
    running.start()
    try:
        with Writers(pause_s=PAUSE_S):
            for _ in range(3):
                before = len(rounds)
                results = Lake(db.settings).verify()
                assert statuses(results) == {"matched"}, results
                until = time.monotonic() + 30
                while not any(isinstance(r, dict) and any(r["tables"].values()) for r in rounds[before:]):
                    assert running.is_alive() and time.monotonic() < until, (ended, rounds[before:])
                    time.sleep(0.05)
    finally:
        db.cdc.stop()
        running.join(30)
    assert not running.is_alive() and not ended and db.cdc.status()["last_error"] is None
    # While a check brings the copy up to date, the schedule can't. It tries again.
    assert not [r for r in rounds if isinstance(r, Exception) and not isinstance(r, state.Busy)], rounds


def test_the_page(db, press):
    db.cdc.init(["orders"])
    db.execute("DELETE FROM orders WHERE id = -1")
    at = open_page(db.settings, "verify")
    press(at)
    click(at, "Check now")
    assert at.dataframe[0].value["result"].tolist() == ["✓ identical"] * len(ENGINES) and not at.exception
    assert next(m for m in at.metric if m.label == "Log position").help == "Both sides were read at this place in MySQL's log"
    press(at)
    assert any("Position in MySQL's log" in m.value for m in at.markdown)
