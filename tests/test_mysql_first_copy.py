"""The first copy from MySQL belongs to exactly one place in the binlog (sources/mysql/log.py).

The tests with a server need a disposable MySQL (not MariaDB) whose user may change settings, else they are skipped:

    PG2LAKE_TEST_MYSQL="host=127.0.0.1 port=53306 user=root password=test"
"""

import os
import random
import threading
import time
from contextlib import contextmanager

import pytest

pymysql = pytest.importorskip("pymysql")
pytest.importorskip("pymysqlreplication")

from pymysqlreplication import BinLogStreamReader  # noqa: E402

from pg2lake.cdc import CDC, CDCError, iceberg, state  # noqa: E402
from pg2lake.connection.config import make_settings  # noqa: E402
from pg2lake.copies import lakehouse  # noqa: E402
from pg2lake.sources.mysql import log, row_values, source  # noqa: E402

URL = os.environ.get("PG2LAKE_TEST_MYSQL")
needs_mysql = pytest.mark.skipif(not URL, reason="set PG2LAKE_TEST_MYSQL to a disposable MySQL")
DB = "pg2lake_first"
TABLES = ["orders", "items", "no key"]


# ---------------------------------------------------------------- without a server


def test_positions():
    """They go up within a file and from file to file, fit in 64 bits, and survive being written as text."""
    places = [("binlog.000001", 4), ("binlog.000001", 2**40 - 1), ("binlog.000002", 4), ("binlog.999999", 157),
              ("a.b-bin.1000000", 4), ("binlog.8388607", 2**40 - 1)]
    numbers = [log.position(*place) for place in places]
    assert numbers == sorted(set(numbers)) and numbers[-1] < 2**63
    assert [log.position_number(log.position_text(n)) for n in numbers] == numbers
    assert log.position_text(numbers[2]) == "000002:4"


def test_a_position_that_does_not_fit():
    """Better no copy than a wrong position."""
    with pytest.raises(ValueError, match="too large"):
        log.position("binlog.000001", 2**40)


# ---------------------------------------------------------------- with a server


def login():
    """How PyMySQL connects to the test server."""
    parts = source._parse(URL)
    return {"host": parts["host"], "port": int(parts["port"]), "user": parts["user"], "password": parts["password"]}


def connection():
    """A new autocommit connection to the test database."""
    return pymysql.connect(**login(), database=DB, autocommit=True)


@contextmanager
def own_statistics(cursor):
    """MySQL's statistics of statements are for the whole server. Tests that need them empty, or turn parts of them off, take turns, also
    with those of another run on the same server."""
    digests, name = "performance_schema.events_statements_summary_by_digest", "pg2lake tests: statistics"
    cursor.execute("SELECT GET_LOCK(%s, 600)", [name])
    assert cursor.fetchone()[0] == 1, "another test run has the server's statistics for too long"
    try:
        cursor.execute(f"TRUNCATE {digests}")
        yield
        cursor.execute(f"TRUNCATE {digests}")
    finally:
        cursor.execute("SELECT RELEASE_LOCK(%s)", [name])


@pytest.fixture(params=["REPEATABLE-READ", "READ-COMMITTED"])
def db(request, tmp_path):
    """The test database, with each of the usual isolation levels."""
    with database(request.param, tmp_path) as cursor:
        yield cursor


@contextmanager
def database(isolation, home):
    """A cursor in a database with three tables. The server's settings are put back."""
    server = pymysql.connect(**login(), autocommit=True)
    with server.cursor() as cursor:
        cursor.execute("SELECT @@GLOBAL.transaction_isolation, @@GLOBAL.binlog_row_metadata")
        before = cursor.fetchone()
        cursor.execute("SET GLOBAL transaction_isolation = %s, GLOBAL binlog_row_metadata = 'FULL'", [isolation])
        cursor.execute(f"DROP DATABASE IF EXISTS {DB}")
        cursor.execute(f"CREATE DATABASE {DB}")
        cursor.execute(f"USE {DB}")
        cursor.execute("CREATE TABLE orders (id INT PRIMARY KEY, v INT)")
        cursor.execute("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
        cursor.execute("CREATE TABLE `no key` (id INT, v INT)")
        for table in TABLES:
            cursor.executemany(f"INSERT INTO `{table}` VALUES (%s, %s)", [(-n, n) for n in range(1, 201)])
        cursor.settings = make_settings(URL, schema=DB, kind="mysql", home=home)
        cursor.home = home
        yield cursor
        cursor.execute(f"DROP DATABASE {DB}")
        cursor.execute("SET GLOBAL transaction_isolation = %s, GLOBAL binlog_row_metadata = %s", before)
    server.close()


class Writers:
    """Sessions that change all three tables in every transaction, without pause or with one of `pause_s` after each."""

    def __init__(self, count=4, pause_s=0.0):
        """Start them, and wait until all have written something."""
        self.stop, self.done, self.errors, self.pause_s = threading.Event(), [0] * count, [], pause_s
        self.threads = [threading.Thread(target=self._write, args=(i,)) for i in range(count)]
        for thread in self.threads:
            thread.start()
        while not all(self.done) and not self.errors:
            time.sleep(0.01)

    def _write(self, me):
        """Write until stop. MySQL sometimes ends a transaction because of a deadlock with another writer, although each has
        its own rows: it is tried again, as an application does."""
        r, conn = random.Random(me), connection()
        try:
            while not self.stop.is_set():
                try:
                    self._transaction(conn, r, me)
                    self.done[me] += 1
                    if self.pause_s:
                        self.stop.wait(self.pause_s)
                except pymysql.err.OperationalError as error:
                    if error.args[0] != pymysql.constants.ER.LOCK_DEADLOCK:
                        raise
                    conn.rollback()
        except Exception as error:
            self.errors.append(error)
        finally:
            conn.close()

    def _transaction(self, conn, r, me):
        """Add a row to every table, change one and delete one."""
        n = self.done[me] * 100 + me
        with conn.cursor() as c:
            c.execute("BEGIN")
            for table in TABLES:
                c.execute(f"INSERT INTO `{table}` VALUES (%s, %s)", [n, r.randrange(1000)])
            old = r.randrange(self.done[me] + 1) * 100 + me
            c.execute("UPDATE orders SET v = v + 1 WHERE id = %s", [old])
            c.execute("DELETE FROM items WHERE id = %s", [old])
            c.execute("ROLLBACK" if r.random() < 0.1 else "COMMIT")

    def __enter__(self):
        """Used as a block."""
        return self

    def __exit__(self, *_):
        """Stop them all. An error in one of them fails the test, because less was written than it looks."""
        self.stop.set()
        for thread in self.threads:
            thread.join()
        assert not self.errors


def copied(settings, table):
    """The rows of the Iceberg copy, sorted."""
    con = lakehouse.connect_all(settings)[0]
    try:
        return sorted(con.execute(f'SELECT id, v FROM iceberg."{table}"').fetchall())
    finally:
        con.close()


def rows_of(db, table):
    """The rows in MySQL, sorted."""
    db.execute(f"SELECT id, v FROM `{table}`")
    return sorted(db.fetchall())


def replay(p, copies):
    """Apply everything after the first copy's position to the rows of the copies. Fails if an old row isn't there."""
    file, offset = log.position_text(p.position).split(":")
    stream = BinLogStreamReader(connection_settings=login(), server_id=random.randint(10**6, 10**9),
                                log_file=f"{p.log_name}.{file}", log_pos=int(offset), resume_stream=True,
                                only_events=row_values.ROW_EVENTS, only_schemas=[DB])
    count = 0
    for event in stream:
        for old, new in row_values.read_rows(event):
            count += 1
            if old:
                copies[event.table].remove(tuple(map(int, old)))
            if new:
                copies[event.table].append(tuple(map(int, new)))
    stream.close()
    return count


@needs_mysql
def test_copy_and_position_match_while_others_write(db, monkeypatch):
    """The copy plus everything in the binlog after its position is what MySQL has, in every table."""
    write = iceberg.formats.write
    monkeypatch.setattr(iceberg.formats, "write", lambda *a, **k: (time.sleep(0.3), write(*a, **k))[1])     # time to differ
    with Writers():
        counts = CDC(db.settings).init(TABLES)
        time.sleep(0.1)
    p = state.load(db.settings.warehouse)
    copies = {t: copied(db.settings, t) for t in TABLES}
    assert counts == {t: len(rows) for t, rows in copies.items()}
    assert replay(p, copies) > 100
    for table in TABLES:
        assert sorted(copies[table]) == rows_of(db, table), table


@needs_mysql
def test_what_is_saved(db):
    """The server and the name of the log are kept with the position, and nothing is left on the server."""
    CDC(db.settings).init(TABLES)
    p = state.load(db.settings.warehouse)
    db.execute("SELECT @@server_uuid")
    assert p.server == db.fetchone()[0] and p.state == "replicating" and p.keys == {"orders": [0], "items": [0], "no key": []}
    db.execute("SHOW BINARY LOGS")
    assert f"{p.log_name}.{log.position_text(p.position).split(':')[0]}" == db.fetchall()[-1][0]
    db.execute("SELECT count(*) FROM information_schema.processlist WHERE db = %s AND id <> connection_id()", [DB])
    assert db.fetchone()[0] == 0


@needs_mysql
def test_writers_wait_only_a_moment(db, monkeypatch):
    """The lock is gone before the copying begins."""
    seen = []

    def insert_meanwhile(*args, **kwargs):
        """A write from another session, while the tables are copied."""
        with connection() as other, other.cursor() as c:
            c.execute("SET SESSION lock_wait_timeout = 1")
            seen.append(c.execute("INSERT INTO orders VALUES (%s, 0)", [1000 + len(seen)]))
        return write(*args, **kwargs)

    write = iceberg.formats.write
    monkeypatch.setattr(iceberg.formats, "write", insert_meanwhile)
    assert CDC(db.settings).init(TABLES)["orders"] == 200
    assert seen == [1, 1, 1]


@needs_mysql
def test_a_long_transaction_makes_setup_give_up(db, monkeypatch):
    """It doesn't wait for ever, says why, and other writers can go on. Afterwards setup works."""
    monkeypatch.setattr(log, "LOCK_WAIT_S", 1)
    with connection() as busy, busy.cursor() as c:
        c.execute("BEGIN")
        c.execute("UPDATE items SET v = 0 WHERE id = -1")
        with pytest.raises(ValueError, match="long transaction"):
            CDC(db.settings).init(TABLES)
        assert state.load(db.settings.warehouse) is None and lakehouse.list_tables(db.settings) == []
        db.execute("INSERT INTO orders VALUES (5000, 1)")
        c.execute("COMMIT")
    assert CDC(db.settings).init(TABLES)["orders"] == 201


@needs_mysql
@pytest.mark.parametrize("change", ["TRUNCATE TABLE items", "ALTER TABLE items ADD x INT", "ALTER TABLE items MODIFY v BIGINT"])
def test_a_table_that_changes_during_the_copy(db, monkeypatch, change):
    """Setup fails with a reason, and leaves nothing behind."""
    write, changed = iceberg.formats.write, []

    def change_first(*args, **kwargs):
        """Change the second table while the first one is being copied."""
        if not changed:
            changed.append(db.execute(change))
        return write(*args, **kwargs)

    monkeypatch.setattr(iceberg.formats, "write", change_first)
    with pytest.raises((ValueError, CDCError), match="changed|column"):
        CDC(db.settings).init(TABLES)
    assert state.load(db.settings.warehouse) is None and lakehouse.list_tables(db.settings) == []


@needs_mysql
def test_after_a_crash_setup_starts_again(db, monkeypatch):
    """A first copy that was killed leaves its plan. The next setup clears it away, and MySQL isn't locked."""
    with monkeypatch.context() as m:
        m.setattr(iceberg, "write_snapshots", lambda *a: (_ for _ in ()).throw(KeyboardInterrupt))
        m.setattr(CDC, "_undo", lambda *a: None)                              # as if the process was gone
        with pytest.raises(KeyboardInterrupt):
            CDC(db.settings).init(TABLES)
    assert state.load(db.settings.warehouse).state == "snapshot"
    db.execute("INSERT INTO orders VALUES (5000, 1)")
    assert CDC(db.settings).init(TABLES)["orders"] == 201
    assert copied(db.settings, "orders") == rows_of(db, "orders")


@needs_mysql
def test_the_reading_session_cannot_write(db):
    """DuckDB's connection isn't read-only here, so MySQL has to refuse."""
    with log.connect(db.settings) as conn:
        p = state.Pipeline(columns={t: [] for t in TABLES}, types={}, keys={})
        log.plan(conn, DB, p, "", [])                # as in setup: which server it is
        with log.first_snapshot(db.settings, conn, p) as (_, clock, con):
            assert abs(clock - time.time()) < 60
            with pytest.raises(Exception, match="READ ONLY"):
                log._send(con, f"DELETE FROM {DB}.orders")
    assert len(rows_of(db, "orders")) == 200
