"""MySQL's changes reach the Iceberg copies exactly, whatever is interrupted (cdc/ with sources/mysql/log.py and messages.py).

The tests with a server need a disposable MySQL, see test_mysql_first_copy.py.
"""

import contextlib
import os
import random
import signal
import subprocess
import sys
import threading
import time
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

pymysql = pytest.importorskip("pymysql")
pytest.importorskip("pymysqlreplication")

import test_mysql_values as values  # noqa: E402
from parts import rounds  # noqa: E402
from s3_server import URL as S3_URL  # noqa: E402
from s3_server import s3_folder  # noqa: E402
from small_disk import SmallDisk  # noqa: E402
from test_mysql_collector import until  # noqa: E402
from test_mysql_first_copy import DB, TABLES, Writers, copied, database, login, needs_mysql, rows_of  # noqa: E402

from pg2lake.cdc import CDC, CDCError, change_log, history, iceberg, replications, state, versions  # noqa: E402
from pg2lake.cdc.main import NotReady, S3Unavailable  # noqa: E402
from pg2lake.cli.main import main  # noqa: E402
from pg2lake.connection.config import build_dsn, make_settings, to_environment  # noqa: E402
from pg2lake.copies.lakehouse import get_catalog  # noqa: E402
from pg2lake.sources.changes import LogBroken, LogWaits  # noqa: E402
from pg2lake.sources.mysql import binlog, cascades, collector, log, messages, spool, statements  # noqa: E402
from pg2lake.storage import disk_space, iceberg_files  # noqa: E402
from pg2lake.verify.rowcheck import MATCHED, RowCheck  # noqa: E402

pytestmark = pytest.mark.filterwarnings("ignore::DeprecationWarning")


# ---------------------------------------------------------------- without a server

@pytest.mark.parametrize("sql, expected", [
    ("TRUNCATE orders", ("truncate", ["orders"])), ("truncate table `shop`.`Orders` /* xid=9 */", ("truncate", ["orders"])),
    ("TRUNCATE other.orders", None), ("TRUNCATE orders_old", None),
    ("ALTER TABLE orders ADD c INT", "stop"), ("ALTER TABLE orders ADD COLUMN (c INT, d INT)", "stop"),
    ("/* tool */ ALTER TABLE shop . orders DROP c", "stop"), ("ALTER TABLE orders ADD INDEX (v), MODIFY v BIGINT", "stop"),
    ("ALTER TABLE orders ADD `index` INT", "stop"), ("ALTER TABLE orders ADD v2 INT COMMENT 'a, ADD INDEX (x)'", "stop"),
    ("ALTER TABLE orders DROP PRIMARY KEY, ADD PRIMARY KEY (v)", "stop"), ("ALTER TABLE orders ADD CONSTRAINT p PRIMARY KEY (v)", "stop"),
    ("ALTER TABLE orders RENAME TO gone", "stop"), ("ALTER TABLE new RENAME TO orders", "stop"), ("ALTER TABLE new RENAME AS shop.orders", "stop"),
    ("ALTER TABLE orders ENGINE=MyISAM", "stop"), ("ALTER TABLE orders EXCHANGE PARTITION p WITH TABLE x", "stop"),
    ("ALTER TABLE orders CONVERT TO CHARACTER SET latin1", "stop"), ("ALTER TABLE orders RENAME COLUMN v TO w", "stop"),
    ("ALTER TABLE orders ADD INDEX i (v, id), ADD UNIQUE KEY (v), ALGORITHM=INPLACE, LOCK=NONE", None),
    ("ALTER TABLE orders ADD CONSTRAINT `a b` FOREIGN KEY (v) REFERENCES items (id) ON DELETE CASCADE", None),
    ("ALTER TABLE orders ENGINE = InnoDB", None), ("ALTER TABLE orders COMMENT = 'DROP v, x'", None), ("ALTER TABLE orders AUTO_INCREMENT=9", None),
    ("ALTER TABLE orders ALTER COLUMN v SET DEFAULT 3", None), ("ALTER TABLE orders DROP INDEX i, RENAME INDEX a TO b", None),
    ("ALTER TABLE items2 ADD orders INT", None), ("ALTER TABLE other.orders ADD c INT", None),
    ("DROP TABLE IF EXISTS a, `orders`", "stop"), ("DROP TABLE `a``orders`", None), ("DROP /*!40005 TEMPORARY */ TABLE IF EXISTS `orders`", None),
    ("RENAME TABLE orders TO _old, _new TO orders", "stop"), ("DROP DATABASE shop", "stop"), ("DROP DATABASE IF EXISTS `shop`", "stop"),
    ("DROP DATABASE orders", None), ("CREATE TABLE IF NOT EXISTS orders (id INT)", None), ("CREATE INDEX i ON orders (v)", None),
    ("DROP INDEX i ON orders", None), ("ANALYZE TABLE orders", None), ("CREATE DEFINER=`a`@`b` TRIGGER t AFTER INSERT ON orders FOR EACH ROW SET @a = 1", None),
    ("CREATE ALGORITHM=UNDEFINED VIEW w AS SELECT * FROM orders", None), ("INSERT INTO orders VALUES (1)", "stop"),
    ("UPDATE items SET v = 1", "stop"), ("LOAD DATA INFILE 'x' INTO TABLE orders", "stop"), ("BEGIN", None)])
def test_what_a_statement_does(sql, expected):
    """It empties a table, changes one in a way that can't be repeated, or leaves it alone."""
    found = statements.effect(sql, "shop", "shop", {"orders", "items"})
    assert (found and found[0]) == expected if expected in ("stop", None) else found == expected


def test_a_place_beyond_4_gb():
    """An event only has the last 32 bits of its place."""
    event = SimpleNamespace(end=50, size=100)
    assert messages._place((7 << 40) + (1 << 32) - 60, event) == (7 << 40) + (1 << 32) - 50
    assert messages._place((7 << 40) + 4, SimpleNamespace(end=104, size=100)) == (7 << 40) + 4


def event(kind, body, end):
    """An event as MySQL sends it, without a checksum."""
    return binlog.Event(binlog.HEADER.pack(9, kind, 1, 19 + len(body), end, 0) + body)


def query(sql, end, variables=b""):
    """A statement run in the database shop."""
    return event(binlog.QUERY, bytes(8) + bytes([4]) + bytes(2) + len(variables).to_bytes(2, "little") + variables + b"shop\0" + sql, end)


@pytest.mark.parametrize("sql, by_mode", [
    # what each statement does with: no mode, ANSI_QUOTES, NO_BACKSLASH_ESCAPES, a mode that isn't known
    (r"ALTER TABLE orders COMMENT='\', DROP COLUMN v, ADD COLUMN w VARCHAR(10) DEFAULT 'x'", (None, None, "stop", "stop")),
    (r"ALTER TABLE orders COMMENT='it\'s', ADD INDEX (v)", (None, None, None, None)),
    (r'ALTER TABLE orders ADD INDEX "a\" (v), DROP COLUMN v, ADD INDEX "b" (v)', (None, "stop", "stop", "stop")),
    ("ALTER TABLE orders COMMENT='it''s, DROP v'", (None, None, None, None))])
def test_backslashes_in_quotes(sql, by_mode):
    """The session's sql_mode decides whether a backslash protects a quote. If it isn't known, any doubt stops replication."""
    modes = (0, statements.ANSI_QUOTES, statements.NO_BACKSLASH_ESCAPES, None)
    found = [statements.effect(sql, "shop", "shop", {"orders"}, mode) for mode in modes]
    assert tuple(f and f[0] for f in found) == by_mode


@pytest.mark.parametrize("sql, any_case, expected", [
    ("TRUNCATE TABLE other", True, None), ("TRUNCATE other", True, None), ("DROP TABLE IF EXISTS other", True, None),
    ("RENAME TABLE other TO another", True, None), ("TRUNCATE TABLE `table`", True, ("truncate", ["table"])),
    ("TRUNCATE TABLE shop.table", True, ("truncate", ["table"])), ("TRUNCATE truncate", True, ("truncate", ["truncate"])),
    ("DROP TABLE a, `to`", True, ("stop", ["to"])),
    ("TRUNCATE Orders", True, ("truncate", ["orders"])), ("TRUNCATE Orders", False, None), ("TRUNCATE orders", False, ("truncate", ["orders"])),
    ("TRUNCATE Shop.orders", False, None), ("TRUNCATE Shop.orders", True, ("truncate", ["orders"])),
    ("DROP DATABASE Shop", False, None), ("ALTER TABLE Orders ADD c INT", False, None), ("ALTER TABLE orders ADD c INT", False, ("stop", ["orders"]))])
def test_names_in_statements(sql, any_case, expected):
    """Tables can be called like keywords, and on some servers Orders and orders are two tables."""
    assert statements.effect(sql, "shop", "shop", {"orders", "table", "to", "truncate"}, any_case=any_case) == expected


def test_quotes_within_quoted_names():
    """With ANSI_QUOTES a name can be in double quotes, and a double quote in it is written twice."""
    for sql in ('TRUNCATE TABLE "sho""p".orders', 'TRUNCATE TABLE "sho""p"."orders"', 'TRUNCATE TABLE `sho"p`.orders'):
        assert statements.effect(sql, "x", 'sho"p', {"orders"}, statements.ANSI_QUOTES) == ("truncate", ["orders"]), sql
    assert statements.effect('TRUNCATE "or""ders"', "shop", "shop", {'or"ders'}, statements.ANSI_QUOTES) == ("truncate", ['or"ders'])
    assert statements.effect('ALTER TABLE orders ADD c INT COMMENT "a""b"', "shop", "shop", {"orders"}) == ("stop", ["orders"])


@pytest.mark.parametrize("sql, ours", [
    ("UPDATE archive SET orders = 1", False), ("UPDATE archive a JOIN orders o ON a.id = o.id SET o.v = 1", True),
    ("UPDATE archive a JOIN (SELECT CAST(v AS CHAR CHARACTER SET utf8mb4) c FROM items) i JOIN orders SET v = 1", True),
    ("UPDATE LOW_PRIORITY IGNORE `orders` SET v = 'archive'", True), ("UPDATE `set`, orders SET v = 1", True),
    ("DELETE FROM archive WHERE id IN (SELECT id FROM orders)", False), ("DELETE a, o FROM archive a JOIN orders o WHERE a.id = o.id", True),
    ("DELETE FROM a, orders USING archive a JOIN orders WHERE 1", True), ("DELETE QUICK FROM shop.orders", True),
    ("INSERT INTO archive (orders) VALUES ('orders')", False), ("INSERT INTO archive SELECT * FROM orders", False),
    ("INSERT orders VALUES (1)", True), ("INSERT INTO shop.orders (id) VALUES (1)", True), ("REPLACE INTO orders SET id = 1", True),
    ("INSERT INTO archive VALUES (1) ON DUPLICATE KEY UPDATE orders = 1", False), ("LOAD DATA INFILE 'x' INTO TABLE orders", True),
    ("INSERT INTO archive VALUE ('orders')", False),
    # tables that are joined, but only read
    ("DELETE a FROM orders_archive AS a JOIN orders AS o ON a.id = o.id WHERE a.private = 'secret'", False),
    ("DELETE a.* FROM archive a, orders", False), ("DELETE QUICK shop.archive FROM archive JOIN orders USING (id)", False),
    ("DELETE FROM a USING archive a JOIN orders USING (id) WHERE 1", False), ("DELETE FROM a.* USING archive a, orders o", False),
    ("UPDATE archive a JOIN orders o ON a.id = o.id SET a.v = o.v, a.w = IF(o.v, o.id, 1) WHERE o.v = 1", False),
    ("UPDATE archive JOIN orders SET shop.archive.v = orders.v", False),
    # the same with tables that are changed, or where that isn't certain
    ("DELETE o FROM archive a JOIN orders PARTITION (p0, p1) AS o", True), ("DELETE O FROM archive a JOIN orders o", True),
    ("DELETE a, shop.orders.* FROM archive a JOIN orders", True), ("DELETE FROM o USING archive a JOIN (orders o) WHERE 1", True),
    ("DELETE x FROM archive a JOIN orders", True), ("DELETE `o` FROM archive a LEFT JOIN shop.orders `o` ON 1", True),
    ("UPDATE archive a JOIN orders o SET a.v = 1, o.v = 2", True), ("UPDATE archive a JOIN orders o SET a.v = 1, v = 2", True),
    ("UPDATE archive a JOIN orders o SET a.v = (SELECT 1, 2), shop.o.v = 2", True), ("UPDATE orders SET orders.v = 1", True),
    ("UPDATE archive a JOIN orders PARTITION (p0) o SET o.v = 1", True), ("UPDATE archive a, orders AS `a b` SET `a b`.v = 1", True),
    ("WITH x AS (SELECT 1) UPDATE orders SET v = 1", True), ("/* x */ /*!40000 DELETE */ FROM orders", True)])
def test_what_a_logged_statement_changes(sql, ours):
    """Only tables that it changes count, not columns, values, or tables that it reads."""
    assert statements.effect(sql, "shop", "shop", {"orders"}) == (("stop", ["orders"]) if ours else None)


@pytest.mark.parametrize("table, sql", [
    ("set", "UPDATE shop.set SET v = 1"), ("set", "UPDATE archive a, shop . set SET v = 1"), ("where", "DELETE FROM shop.where WHERE id = 1"),
    ("values", "INSERT INTO shop.values VALUES (1)"), ("select", "INSERT shop.select SELECT 1"), ("table", "REPLACE INTO shop.table SET id = 1"),
    ("ignore", "DELETE shop.ignore FROM shop.ignore, archive AS shop"), ("quick", "DELETE a, quick FROM archive a JOIN quick"),
    ("quick", "DELETE QUICK IGNORE shop.quick.* FROM quick JOIN archive shop"), ("quick", "DELETE quick.* FROM quick JOIN archive"),
    ("ignore", "DELETE FROM shop.ignore USING shop.ignore, archive AS shop"), ("ignore", "UPDATE shop.ignore, archive shop SET shop.ignore.v = 1"),
    ("value", "INSERT INTO value VALUES (1)"), ("value", "INSERT value VALUE (1)"), ("value", "INSERT INTO value (id) VALUES (1)")])
def test_tables_named_like_a_keyword(table, sql):
    """MySQL allows these without quotes."""
    assert statements.effect(sql, "shop", "shop", {table}) == ("stop", [table])
    assert statements.effect(sql, "shop", "shop", {"orders"}) is None


@pytest.mark.parametrize("sql", [
    "INSERT INTO archive VALUE (1)", "REPLACE archive VALUE (1)", "INSERT IGNORE INTO other.value VALUE (1)", "INSERT archive (value) VALUE (1)",
    "INSERT LOW_PRIORITY IGNORE INTO shop.archive PARTITION (p0) VALUE (1)"])
def test_the_word_value_is_not_the_table(sql):
    """In its place as a keyword, or as a table of another database."""
    assert statements.effect(sql, "shop", "shop", {"value"}) is None
    assert statements.effect(sql.replace("archive", "value").replace("other.", ""), "shop", "shop", {"value"}) == ("stop", ["value"])


def test_a_statement_whose_mode_is_unknown():
    """It changes a column only if both settings are on, so replication must stop to be safe."""
    sql = r"""ALTER TABLE "sho""p".orders COMMENT='\', DROP COLUMN v, ADD COLUMN label VARCHAR(10) DEFAULT 'x'"""
    both = statements.ANSI_QUOTES | statements.NO_BACKSLASH_ESCAPES
    assert statements.effect(sql, "x", 'sho"p', {"orders"}, both) == ("stop", ["orders"])
    assert statements.effect(sql, "x", 'sho"p', {"orders"}, None) == ("stop", ["orders"])
    assert statements.effect("ALTER TABLE orders ADD INDEX (v)", "shop", "shop", {"orders"}, None) is None


@pytest.mark.parametrize("sql, kept, noted", [
    (b"DELETE FROM orders_archive WHERE v = 'secret'", False, True),          # our table's name is part of another one
    (b"DELETE FROM orders_archive WHERE v = 'orders secret'", False, True),   # or of a value
    (b"DELETE FROM orders_archive WHERE v = 'orders' AND private = 'secret'", False, True),        # or all of a value
    (b"DELETE FROM orders_archive WHERE orders = 1 AND private = 'secret'", False, True),          # or a column
    (b"DELETE FROM old_orders WHERE v = 'secret'", False, False), (b"DELETE FROM orders WHERE v = 'secret'", True, False)])
def test_a_statement_within_a_transaction(sql, kept, noted):
    """Only one about a replicated table is saved. For a watched one there is a note, without its values."""
    parent = ("shop", "orders_archive")
    rules = [{"parent": list(parent), "child": ["shop", "orders"], "columns": ["id"], "delete": True, "update": False}]
    owner = SimpleNamespace(settings=SimpleNamespace(schema="shop"), tables={"orders"}, plan=SimpleNamespace(any_case=True), watching={parent},
                            finder=cascades.Finder(rules), tick=lambda *_: None, check_room=lambda *_: None)
    saved = []
    reader = collector._Reader(owner, SimpleNamespace(add=saved.append), 1, 4)
    for text in (b"BEGIN", sql):
        reader._statement(query(text, 100))
    notes = [cascades.read_note(raw) for raw in saved if raw[4] == binlog.NOTE]
    assert any(sql in raw for raw in saved) is kept and any(b"secret" in raw for raw in saved) is kept
    assert ((parent, "delete", []) in notes) is noted and bool(notes) is noted


def test_replaced_before_saving_begins(tmp_path, monkeypatch):
    """The log is never saved for the tables of a plan that was replaced: that can only happen before saving has begun."""
    settings = make_settings("mysql://me@localhost:1/shop", schema="shop", kind="mysql", home=tmp_path)
    plan = lambda table: state.Pipeline(columns={table: []}, types={table: []}, keys={table: []}, state="replicating")  # noqa: E731
    state.save(settings.warehouse, plan("orders"))
    cdc, seen = CDC(settings), []

    @contextlib.contextmanager
    def collecting(settings, p, wait_s=2):
        """Another process tries to replace the plan just now."""
        with pytest.raises(state.Busy), state.lock(settings.warehouse):
            pass
        seen.append(p.tables)
        yield None
    monkeypatch.setattr(cdc.source, "collecting", collecting)
    monkeypatch.setattr(cdc, "run_once", cdc.stop)
    monkeypatch.setattr("pg2lake.cdc.main.BUSY_RETRY_S", 0)
    with state.lock(settings.warehouse):             # that process was first
        said = []

        def told(result):
            """The run has to wait."""
            said.append(result)
        thread = threading.Thread(target=cdc.start, args=(told,))
        thread.start()
        until(lambda: said)
        state.save(settings.warehouse, plan("items"))
    thread.join(20)
    assert isinstance(said[0], state.Busy) and seen == [["items"]] and not thread.is_alive()


def test_the_sql_mode_of_a_statement():
    """Where MySQL writes it, and events without it."""
    mode = (1 << 20).to_bytes(8, "little")
    assert binlog.sql_mode(query(b"x", 9, b"\0" + bytes(4) + b"\1" + mode + b"\6\3std\0")) == 1 << 20
    assert binlog.sql_mode(query(b"x", 9, b"\1" + mode)) == 1 << 20
    assert binlog.sql_mode(query(b"x", 9)) is None and binlog.sql_mode(query(b"x", 9, b"\6\3std\0")) is None


def test_a_one_phase_xa_transaction(tmp_path, monkeypatch):
    """Its changes are held until its end is known. Then they come out as in any other: marks once, and each at its own place."""
    from pg2lake.sources.changes import Begin, Commit, OutOfDate

    rules = [{"parent": ["shop", "a"], "child": ["shop", "orders"], "columns": ["id"], "delete": True, "update": False}]
    plan = SimpleNamespace(tables=["orders"], cascades=rules, any_case=True, position=1 << 40 | 4, columns={"orders": []}, types={"orders": []})
    monkeypatch.setattr(messages.row_values, "Decoder", lambda description: None)
    found = []
    for number, one_phase in enumerate((False, True)):
        into, at = spool.Spool(tmp_path / str(number), 1 << 40 | 4), 4
        into.new_file(spool.Head("server", "binlog", 1 << 40 | 4, 1 << 40 | 4, 1, "00"))
        note = lambda end: cascades.note(event(32, bytes(30), end), ("shop", "a"), "delete", [])  # noqa: E731
        makes = [note, note]
        if one_phase:
            makes = [lambda end: query(b"XA START X'31',X'',1", end), *makes, lambda end: event(binlog.XA_PREPARE, b"\1" + bytes(12), end)]
        starts = []
        for make in makes:
            starts.append(1 << 40 | at)
            at += make(0).size
            into.add(make(at).raw)
        end = 1 << 40 | at
        into.commit(end - 1, end, end, 9), into.flush(), into.close()
        got = list(messages.read(tmp_path / str(number), "shop", plan, end))
        assert [type(m) for _, m, _ in got] == [Begin, OutOfDate, Commit]
        found.append(got[1][0] == starts[one_phase])
    assert found == [True, True]


def test_a_logged_transaction_that_was_undone(tmp_path):
    """MySQL can log one that ends with ROLLBACK. Its rows are not kept, and don't end up in the next transaction."""
    into = spool.Spool(tmp_path, 1 << 40 | 4)
    into.new_file(spool.Head("server", "binlog", 1 << 40 | 4, 1 << 40 | 4, 1, "00"))
    owner = SimpleNamespace(settings=SimpleNamespace(schema="shop"), tables={"orders"}, tick=lambda *_: None, check_room=lambda *_: None)
    reader, at = collector._Reader(owner, into, 1, 4), 4
    named = bytes(8) + b"\x04shop\0\x06orders\0"
    for number, last in ((1, b"ROLLBACK"), (2, b"COMMIT")):
        for make in (lambda end: event(33, b"", end), lambda end: query(b"BEGIN", end), lambda end: event(binlog.TABLE_MAP, named, end),
                     lambda end: event(30, bytes(8) + b"row %d" % number, end), lambda end: query(last, end)):
            at += make(0).size
            reader.take(make(at))
    into.flush()
    found = [[raw[19 + 8:] for raw in events if raw[4] == 30] for _, end, events in spool.transactions(tmp_path, 1 << 40 | 4) if end.commit < end.end]
    assert found == [[b"row 2"]] and into.position == 1 << 40 | at


def test_stopped_while_it_begins(tmp_path, monkeypatch):
    """That counts. A request from before the start was for an earlier run."""
    settings = make_settings("mysql://me@localhost:1/shop", schema="shop", kind="mysql", home=tmp_path)
    state.save(settings.warehouse, state.Pipeline(columns={"orders": []}, types={"orders": []}, keys={"orders": []}, state="replicating"))
    cdc, runs, runner = CDC(settings), [], state.runner

    @contextlib.contextmanager
    def stopped(warehouse):
        """Someone stops it as soon as it has its lock."""
        with runner(warehouse):
            time.sleep(0.01)
            state.request_stop(warehouse)
            yield
    monkeypatch.setattr(cdc.source, "collecting", lambda *_: contextlib.nullcontext())
    monkeypatch.setattr(cdc, "run_once", lambda: runs.append(cdc.stop()))
    state.request_stop(settings.warehouse)
    cdc.start()
    assert len(runs) == 1
    for before in (False, True):
        state.clear_stop_request(settings.warehouse)
        if before:
            state.request_stop(settings.warehouse)
        with monkeypatch.context() as m:
            m.setattr(state, "runner", stopped)
            cdc.start()
        assert len(runs) == 1 and not state.interrupted(settings.warehouse)


def test_stopped_while_an_earlier_request_is_forgotten(tmp_path, monkeypatch):
    """Even in the moment before the file of the earlier request is deleted."""
    settings = make_settings("mysql://me@localhost:1/shop", schema="shop", kind="mysql", home=tmp_path)
    state.save(settings.warehouse, state.Pipeline(columns={"orders": []}, types={"orders": []}, keys={"orders": []}, state="replicating"))
    cdc, unlink, asked = CDC(settings), Path.unlink, []

    def asked_first(path, missing_ok=False):
        """Someone stops it just before this."""
        if path.name.startswith(state.STOP_FILE):
            state.request_stop(settings.warehouse)
            asked.append(path)
        unlink(path, missing_ok)
    monkeypatch.setattr(cdc.source, "collecting", lambda *_: contextlib.nullcontext())
    monkeypatch.setattr(cdc, "run_once", lambda: cdc.stop() or pytest.fail("it wasn't stopped"))
    state.request_stop(settings.warehouse)
    monkeypatch.setattr(Path, "unlink", asked_first)
    cdc.start()
    assert asked and not state.interrupted(settings.warehouse)


def test_saving_that_begins_too_late(tmp_path, monkeypatch):
    """By then the replication may have been set up anew, for other tables. So it doesn't begin at all."""
    settings = make_settings("mysql://me@localhost:1/shop", schema="shop", kind="mysql", home=tmp_path)
    plan = state.Pipeline(columns={"orders": []}, types={"orders": []}, keys={"orders": []}, state="replicating")
    c, go_on, exclusive, collected = collector.Collector(settings, plan), threading.Event(), state.exclusive, []

    def slow(*args):
        """The computer is busy, just before the lock is taken."""
        go_on.wait(20)
        return exclusive(*args)
    monkeypatch.setattr(collector, "START_S", 0.1)
    monkeypatch.setattr(state, "exclusive", slow)
    monkeypatch.setattr(c, "_collect", lambda: collected.append(True))
    c.start(0)
    assert isinstance(c.error, state.Busy) and "didn't begin in time" in str(c.error)
    go_on.set()
    c._thread.join(10)                               # it ends by itself, not because of stop()
    assert not c.alive and not collected and collector.status(settings.warehouse) is None
    c.stop()
    assert "didn't begin in time" in str(c.error)


def test_a_lost_connection_without_a_message(tmp_path, monkeypatch, capsys):
    """pymysql gives an empty one when the connection is gone already, such as at UNLOCK TABLES."""
    import pymysql

    def lost(self):
        """What pymysql raises then."""
        raise pymysql.err.InterfaceError(0, "")
    monkeypatch.setattr(CDC, "status", lost)
    with pytest.raises(SystemExit) as ended:
        main(["cdc", "status", "--kind", "mysql", "--url", "mysql://me@localhost:1/shop", "--home", str(tmp_path)])
    said = capsys.readouterr().err
    assert ended.value.code == 2 and "can't reach MySQL" in said and "InterfaceError" in said


@pytest.mark.parametrize("wrong", [float("nan"), float("inf"), -1])
def test_times_that_are_not_times(tmp_path, wrong):
    """`nan` would pass every comparison, and then nothing is ever due."""
    from pg2lake.cdc.main import check_schedule

    mysql = CDC(make_settings("mysql://me@localhost:1/shop", schema="shop", kind="mysql", home=tmp_path))
    with pytest.raises(CDCError, match="must be a number"):
        mysql._check_options(None, wrong)
    for times in ((wrong, 1, 1), (1, wrong, 1), (1, 1, wrong)):
        with pytest.raises(CDCError):
            check_schedule(*times)


def test_a_limit_for_a_log_that_is_not_saved_here(tmp_path):
    """Postgres keeps its log itself. Nothing is asked of the server."""
    postgres = CDC(make_settings("postgresql://me@localhost:1/x", home=tmp_path))
    with pytest.raises(CDCError, match="keeps its log itself"):
        postgres.configure(log_limit=5)


# ---------------------------------------------------------------- with a server

@pytest.fixture
def db(tmp_path):
    """The test database and its replication, not set up yet."""
    with database("REPEATABLE-READ", tmp_path) as cursor:
        cursor.cdc = CDC(cursor.settings)
        yield cursor


def same(db, tables=TABLES):
    """Every row of the copies is what MySQL has, compared in two ways."""
    for table in tables:
        if table in TABLES:
            assert copied(db.settings, table) == rows_of(db, table), table
        with RowCheck(db.settings, table) as check:
            assert check.check("iceberg")[0] == MATCHED, table


RUNNING = []


@pytest.fixture(autouse=True)
def nothing_left_running():
    """End what a test started with running(), also if the test failed before it could."""
    yield
    while RUNNING:
        cdc, thread = RUNNING.pop()
        cdc.stop(), thread.join(60)


def running(cdc):
    """start() in a thread; its `error` is what it ended with. It is ended after the test at the latest."""
    def run():
        """Keep the error."""
        try:
            cdc.start(lambda result: thread.results.append(result))
        except Exception as error:
            thread.error = error
    thread = threading.Thread(target=run, daemon=True)
    thread.results, thread.error = [], None
    RUNNING.append((cdc, thread))
    thread.start()
    return thread


@needs_mysql
def test_changes_arrive_while_others_write(db, monkeypatch):
    """Rounds of a few changes, over several files of ours and of MySQL."""
    monkeypatch.setattr(messages, "ROUND_CHANGES", 1000), monkeypatch.setattr(spool, "FILE_BYTES", 20_000)
    with Writers():
        db.cdc.init(TABLES, every_s=0.2)
        thread = running(db.cdc)
        for _ in range(3):
            time.sleep(0.8)
            db.execute("FLUSH BINARY LOGS")
    until(lambda: len(thread.results) > 2, 60)
    db.cdc.stop(), thread.join()
    assert thread.error is None and db.cdc.run_once()["held_bytes"] == 0
    same(db)
    assert len(spool.files(collector.folder(db.settings.warehouse))) <= 2           # what was applied is deleted


@needs_mysql
def test_killed_again_and_again(db):
    """`cdc run` is killed at random moments."""
    r = random.Random(3)
    code = "import sys; from pg2lake.cli.main import main; main(['cdc', 'run'])"
    environment = {**os.environ, **to_environment(db.settings), "PG2LAKE_HOME": str(db.home)}
    with Writers():
        db.cdc.init(TABLES, every_s=0.1)
        position = lambda: state.load(db.settings.warehouse).position  # noqa: E731
        before, moved = position(), 0
        for number in range(rounds(6, 4)):
            process = subprocess.Popen([sys.executable, "-c", code], env=environment, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            try:
                until(lambda: collector.active(db.settings.warehouse), 30)
                if number % 2:                           # else it can be killed each time before it saved anything
                    until(lambda: position() > before, 60)
                time.sleep(r.uniform(0, 3))
            finally:
                process.send_signal(signal.SIGKILL)
                said = process.communicate()[0].decode()
            now = position()
            moved, before = moved + (now > before), now
    assert moved >= (number + 1) // 2, said
    db.cdc.run_once()
    same(db)


@needs_mysql
@pytest.mark.parametrize("step", ["apply", "confirm", "save"])
def test_an_error_between_the_steps(db, monkeypatch, step):
    """One table is ahead of the others, or of the plan: nothing is applied twice."""
    db.cdc.init(TABLES)
    with Writers(2):
        time.sleep(0.3)
    calls = []

    def fails(original):
        """Once, at the second call."""
        def wrapped(*args, **kwargs):
            calls.append(1)
            if len(calls) == 2:
                raise RuntimeError("cut")
            return original(*args, **kwargs)
        return wrapped
    where, name = {"apply": (iceberg, "apply"), "confirm": (log, "confirm"), "save": (state, "save")}[step]
    monkeypatch.setattr(messages, "ROUND_CHANGES", 100)
    monkeypatch.setattr(where, name, fails(getattr(where, name)))
    with pytest.raises(RuntimeError, match="cut"):
        db.cdc.run_once()
    db.cdc.run_once()
    same(db)


@needs_mysql
def test_every_type_arrives(db, monkeypatch):
    """Random rows of every type, inserted, changed and deleted after the first copy, with a key and without one. The change log's
    original bytes, read again, give the same values as replication read."""
    read, really = {}, messages.row_values.rows_with_bytes

    def remember(event):
        """rows_with_bytes, keeping what it gave."""
        for old, new, original in really(event):
            operation = "insert" if old is None else "delete" if new is None else "update"
            read[operation, original] = (old, new)          # an insert and a delete can have the same bytes
            yield old, new, original

    monkeypatch.setattr(messages.row_values, "rows_with_bytes", remember)
    names = [f"c{i}" for i in range(len(values.TYPES))]
    columns = ", ".join(f"{n} {t}" for n, t in zip(names, values.TYPES))
    db.execute("SET sql_mode = '', time_zone = '+00:00'")
    for table, key in (("every", " PRIMARY KEY"), ("every2", "")):
        db.execute(f"CREATE TABLE {table} (id INT{key}, {columns}, twice BIGINT AS (id * 2) VIRTUAL) CHARACTER SET utf8mb4")

    def write(table, ids):
        """New rows."""
        for i in ids:
            row = [None if values.R.random() < 0.05 else make() for make in values.TYPES.values()]
            db.execute(f"INSERT INTO {table} (id, {', '.join(names)}) VALUES (%s{', %s' * len(names)})", [i, *row])

    for table in ("every", "every2"):
        write(table, range(100))
    db.cdc.init(["every", "every2"])
    for table in ("every", "every2"):
        write(table, range(100, 250))
        for i in range(0, 250, 3):
            row = [None if values.R.random() < 0.05 else make() for make in values.TYPES.values()]
            db.execute(f"UPDATE {table} SET {', '.join(f'{n} = %s' for n in names)} WHERE id = %s", [*row, i])
        db.execute(f"DELETE FROM {table} WHERE id % 7 = 0")
    done = db.cdc.run_once()["tables"]
    assert done["every"]["changes"] == done["every2"]["changes"] > 250
    monkeypatch.undo()
    for table in ("every", "every2"):
        found = change_log.read(db.settings, table, limit=1000)
        assert len(found) == done[table]["changes"] and len({c.description for c in found}) == 1        # one description per file
        for change in found:
            sent, (old, new) = change_log.explain_message(change, "mysql"), read[change.operation, change.raw_message]
            assert sent["message"].lower() == change.operation
            assert [list(v.values()) if v else None for v in (sent["old"], sent["new"])] == [old, new]
            assert list(sent["new"] or sent["old"]) == ["id", *names, "twice"]
    same(db, ["every", "every2"])


@needs_mysql
def test_messages_can_be_read_again(db):
    """With and without checksums, in a table with more than 250 columns, after files were merged, and next to files from before the
    descriptions were saved."""
    db.execute(f"CREATE TABLE wide (id INT PRIMARY KEY, {', '.join(f'c{i} INT' for i in range(300))})")
    db.execute("INSERT INTO wide (id, c299) VALUES (1, 5)")
    db.cdc.init(["orders", "wide"])
    db.execute("SELECT @@GLOBAL.binlog_checksum")
    checksum, = db.fetchone()
    try:
        for n, setting in enumerate(("NONE", "CRC32")):
            db.execute(f"SET GLOBAL binlog_checksum = '{setting}'")
            other = pymysql.connect(**{**login(), "database": DB}, autocommit=True)          # an open session keeps the old setting
            with other.cursor() as cursor:
                cursor.execute("UPDATE wide SET c299 = %s WHERE id = 1", [70 + n])
                cursor.execute("DELETE FROM orders WHERE id = %s", [-1 - n])
            other.close()
            db.cdc.run_once()
    finally:
        db.execute(f"SET GLOBAL binlog_checksum = '{checksum}'")
    s = db.settings
    after, before = [change_log.explain_message(c, "mysql") for c in change_log.read(s, "wide")]
    assert [m["old"]["c299"] for m in (before, after)] == ["5", "70"] and after["new"]["c299"] == "71" and after["new"]["c0"] is None
    assert change_log.explain_message(change_log.read(s, "orders")[0], "mysql") == {"message": "DELETE", "old": {"id": "-2", "v": "2"}, "new": None}

    oldest = history.change_files(s.warehouse, "orders")[-1].path
    with duckdb.connect() as con:                                       # as an earlier version wrote it
        con.execute(f"CREATE TABLE f AS SELECT * EXCLUDE (description) FROM read_parquet('{oldest}')")
        con.execute(f"COPY f TO '{oldest}' (FORMAT parquet)")
    for merged in (False, True):
        if merged:
            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(change_log, "MERGE_AT", 2)
                change_log.merge_small_files(s, "orders")
            assert len(history.change_files(s.warehouse, "orders")) == 1
        new, old = change_log.read(s, "orders")
        assert new.description and old.description is None and old.before == {"id": "-1", "v": "1"}
        assert change_log.explain_message(new, "mysql")["message"] == "DELETE"
        assert change_log.explain_message(old, "mysql") == {"message": "", "old": None, "new": None}


@needs_mysql
def test_the_change_log(db):
    """Before and after, the time to the microsecond, and TRUNCATE."""
    db.cdc.init(TABLES)
    db.execute("UPDATE orders SET v = 7 WHERE id = -3")
    db.execute("DELETE FROM `no key` WHERE id = -4")
    db.execute("SELECT UNIX_TIMESTAMP(SYSDATE(6))")
    now = float(db.fetchone()[0])
    db.execute("UPDATE orders SET id = 900 WHERE id = -5")
    db.execute(f"TRUNCATE TABLE {DB}.items")
    db.execute("INSERT INTO items VALUES (1, 2)")
    db.cdc.run_once()
    same(db)
    newest, first = change_log.read(db.settings, "orders")
    assert (first.operation, first.before["v"], first.after["v"]) == ("update", "3", "7") and first.raw_message
    assert newest.old_key == {"id": "-5"} and newest.key == {"id": "900"} and abs(newest.committed_at.timestamp() - now) < 1
    assert newest.committed_at.microsecond and first.lsn < first.commit_lsn < newest.lsn
    assert [c.operation for c in change_log.read(db.settings, "items")] == ["insert", "truncate"]
    assert change_log.read(db.settings, "no key")[0].before == {"id": "-4", "v": "4"}


@needs_mysql
def test_harmless_statements(db):
    """What an administrator does every day doesn't stop replication."""
    db.cdc.init(TABLES)
    for sql in ("ALTER TABLE orders ADD INDEX i (v), COMMENT = 'x'", "CREATE INDEX j ON items (v)", "ANALYZE TABLE orders", "OPTIMIZE TABLE items",
                "CREATE TABLE IF NOT EXISTS orders (id INT)", "CREATE TABLE orders_old (id INT)", "ALTER TABLE orders_old ADD c INT",
                "CREATE TRIGGER t BEFORE INSERT ON orders FOR EACH ROW SET NEW.v = 5", "INSERT INTO orders VALUES (1, 1)",
                "CREATE TEMPORARY TABLE items (x INT)", "DROP TEMPORARY TABLE items", "DROP TABLE orders_old"):
        db.execute(sql)
    db.cdc.run_once()
    same(db)


@needs_mysql
@pytest.mark.parametrize("changes, message", [
    (["ALTER TABLE orders ADD c INT"], "added c"),
    (["ALTER TABLE orders DROP v", "ALTER TABLE orders ADD v INT"], "changed with ALTER TABLE"),       # looks the same afterwards
    (["RENAME TABLE orders TO gone", "CREATE TABLE orders LIKE gone"], "changed with RENAME TABLE"),
    (["ALTER TABLE `no key` ADD PRIMARY KEY (id)"], "primary key"),
    (["XA START 'a'", "INSERT INTO orders VALUES (1, 1)", "XA END 'a'", "XA PREPARE 'a'", "XA COMMIT 'a'"], "distributed"),
    (["SET binlog_format = 'STATEMENT'", "INSERT INTO orders VALUES (1, 1)", "SET binlog_format = 'ROW'"], "changed with INSERT")])
def test_what_stops_replication(db, changes, message):
    """The copy stays as it was before, and the reason says what to do."""
    db.cdc.init(TABLES)
    db.execute("INSERT INTO items VALUES (1, 1)")
    db.cdc.run_once()
    before = copied(db.settings, "orders")
    for sql in changes:
        db.execute(sql)
    for _ in range(2):
        with pytest.raises(CDCError, match=message) as error:
            db.cdc.run_once()
    assert "cdc init" in str(error.value) and copied(db.settings, "orders") == before
    assert message in db.cdc.status()["last_error"]["message"]
    db.cdc.drop()
    db.cdc.init(TABLES, replace=True)
    db.execute("INSERT INTO items VALUES (2, 2)")
    db.cdc.run_once()
    with RowCheck(db.settings, "orders") as check:
        assert check.check("iceberg")[0] == MATCHED


@needs_mysql
@pytest.mark.parametrize("table, sql", [
    ("set", "UPDATE {}.set SET v = 2"), ("values", "INSERT INTO {}.values VALUES (2, 2)"), ("value", "INSERT INTO value VALUES (2, 2)")])
def test_a_logged_statement_on_a_table_named_like_a_keyword(db, table, sql):
    """Such a change must not be missed: replication stops."""
    db.execute(f"CREATE TABLE `{table}` (id INT PRIMARY KEY, v INT)")
    db.execute(f"INSERT INTO `{table}` VALUES (1, 1)")
    db.cdc.init([table])
    db.execute("SET binlog_format = 'STATEMENT'")
    db.execute(sql.format(db.settings.schema))
    db.execute("SET binlog_format = 'ROW'")
    with pytest.raises(CDCError, match="changed with"):
        db.cdc.run_once()


@needs_mysql
def test_transactions_that_do_not_count(db):
    """Undone ones, also when a table that can't undo made MySQL log them; and an XA transaction in one step, which does count."""
    db.execute("SELECT @@enforce_gtid_consistency")
    mixed = db.fetchone()[0] == "OFF"                # else MySQL itself refuses such a transaction
    db.execute("CREATE TABLE old (id INT) ENGINE = MyISAM")
    db.cdc.init(TABLES)
    db.execute("INSERT INTO orders VALUES (1, 1)")
    if mixed:
        for sql in ("BEGIN", "INSERT INTO orders VALUES (2, 2)", "INSERT INTO old SELECT id FROM orders", "ROLLBACK"):
            db.execute(sql)
    db.execute("BEGIN"), db.execute("INSERT INTO orders VALUES (3, 3)"), db.execute("ROLLBACK")
    for sql in ("XA START 'b'", "INSERT INTO orders VALUES (4, 4)", "XA END 'b'", "XA COMMIT 'b' ONE PHASE"):
        db.execute(sql)
    db.cdc.run_once()
    same(db)
    assert (4, 4) in copied(db.settings, "orders") and (2, 2) not in copied(db.settings, "orders")


@needs_mysql
def test_a_savepoint(db):
    """What was undone within a transaction doesn't arrive, also when it changed a table that can't undo."""
    db.execute("SELECT @@enforce_gtid_consistency")
    mixed = db.fetchone()[0] == "OFF"
    db.execute("CREATE TABLE old (id INT) ENGINE = MyISAM")
    db.cdc.init(TABLES)
    for sql in ("BEGIN", "INSERT INTO orders VALUES (1, 1)", "SAVEPOINT orders", "INSERT INTO orders VALUES (2, 2)",
                *(["INSERT INTO old SELECT id FROM orders"] if mixed else []), "ROLLBACK TO orders", "COMMIT"):
        db.execute(sql)
    db.cdc.run_once()
    same(db)
    assert (1, 1) in copied(db.settings, "orders")


@needs_mysql
def test_saving_goes_on_when_applying_fails(db, monkeypatch):
    """Nothing is lost meanwhile, and after the problem is solved everything arrives."""
    db.cdc.init(TABLES, every_s=0.2)
    apply = iceberg.apply
    monkeypatch.setattr(iceberg, "apply", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("broken")))
    db.execute("INSERT INTO orders VALUES (1, 1)")
    thread = running(db.cdc)
    until(lambda: (state.load(db.settings.warehouse).last_error or {}).get("message") == "broken")
    db.execute("INSERT INTO orders VALUES (2, 2)")
    db.execute("FLUSH BINARY LOGS")                  # it has to see that the file has ended: later it couldn't know that nothing is missing
    end = log.position(*log.replication.log_end(db.connection))
    until(lambda: collector.status(db.settings.warehouse).position >= end)
    time.sleep(1.1)
    assert thread.is_alive() and replications.listing(db.settings)[0][0].status == replications.FAILED
    db.cdc.stop(), thread.join()
    assert str(thread.error) == "broken"
    db.execute("PURGE BINARY LOGS BEFORE NOW()")     # MySQL no longer has them
    db.execute("SHOW BINARY LOGS")
    assert len(db.fetchall()) == 1
    monkeypatch.setattr(iceberg, "apply", apply)
    db.cdc.run_once()
    same(db)


@needs_mysql
def test_changes_during_a_long_first_copy(db, monkeypatch):
    """MySQL deletes its log before the copying ends."""
    write = iceberg.formats.write

    def slow(*args, **kwargs):
        """Meanwhile, others write and the log is deleted."""
        db.execute("INSERT INTO orders VALUES (%s, 1)", [time.time_ns() % 10**9])
        end = log.position(*log.replication.log_end(db.connection))
        until(lambda: collector.status(db.settings.warehouse).position >= end)
        db.execute("FLUSH BINARY LOGS"), db.execute("PURGE BINARY LOGS BEFORE NOW()")
        return write(*args, **kwargs)
    monkeypatch.setattr(iceberg.formats, "write", slow)
    db.cdc.init(TABLES)
    time.sleep(1.1)
    db.cdc.run_once()
    same(db)
    assert len(copied(db.settings, "orders")) == 203


@needs_mysql
def test_a_log_that_was_deleted(db):
    """Replication stops, says so in every place, and never copies again by itself."""
    db.cdc.init(TABLES)
    db.execute("INSERT INTO orders VALUES (1, 1)")
    db.execute("FLUSH BINARY LOGS")
    time.sleep(1.1)
    db.execute("PURGE BINARY LOGS BEFORE NOW()")
    db.execute("INSERT INTO orders VALUES (2, 2)")
    for _ in range(2):
        with pytest.raises(CDCError, match="Changes are missing.*cdc init"):
            db.cdc.run_once()
    thread = running(db.cdc)
    thread.join(20)
    assert "Changes are missing" in str(thread.error)
    assert any("Changes are missing" in w for w in db.cdc.status()["warnings"])
    assert replications.listing(db.settings)[0][0].status == replications.LOST and len(copied(db.settings, "orders")) == 200
    db.cdc.drop(), db.cdc.init(TABLES, replace=True), db.cdc.run_once()
    same(db)


@needs_mysql
def test_a_full_disk_limit_is_freed_by_applying(db):
    """One transaction takes nearly all of it. After it was applied there is room again, and nothing is missing."""
    db.execute("CREATE TABLE big (id INT PRIMARY KEY, t LONGTEXT)")
    db.cdc.init([*TABLES, "big"], log_limit=2_000_000, every_s=0.3)
    db.execute("INSERT INTO big VALUES (1, REPEAT('x', 1900000))")
    db.execute("INSERT INTO big VALUES (2, REPEAT('y', 1000000))")
    db.execute("INSERT INTO orders VALUES (1, 1)")
    db.cdc.run_once()
    same(db, [*TABLES, "big"])
    db.execute("INSERT INTO big VALUES (3, REPEAT('z', 12000000))")             # more than the limit
    with pytest.raises(LogWaits, match="limit.*must be raised"):
        db.cdc.run_once()
    thread = running(db.cdc)
    until(lambda: any("must be raised" in w for w in CDC(db.settings).status()["warnings"]))
    db.cdc.configure(log_limit=20_000_000)                                      # while it runs
    until(lambda: len(copied_ids(db)) == 3)
    db.cdc.stop(), thread.join()
    assert thread.error is None
    same(db, [*TABLES, "big"])


@needs_mysql
def test_replaced_files_hold_up_the_saving(db, monkeypatch):
    """Saving MySQL's log waits for room, and only the run can make it. So it cleans up before it waits for the log."""
    db.execute("SET SESSION cte_max_recursion_depth = 100000")
    db.execute("INSERT INTO orders WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 50000) SELECT i, i * 7919 FROM n")
    db.cdc.init(TABLES)
    for n in range(4):                               # a few rows, for which the whole file is written again
        db.execute("UPDATE orders SET v = v + 1 WHERE id % 1000 = 0")
        db.cdc.run_once()
    disk = SmallDisk(db.settings.warehouse, monkeypatch)
    monkeypatch.setattr(collector, "KEEP_FREE", disk_space.KEEP_FREE + 10_000_000)
    disk.leave(collector.KEEP_FREE - 300_000)
    db.execute("UPDATE orders SET v = v + 1 WHERE id % 1000 = 0")
    with pytest.raises(LogWaits, match="are free on the disk"):
        db.cdc.run_once()
    plan = state.load(db.settings.warehouse)
    plan.retention_s = 0                              # as if the time had passed
    state.save(db.settings.warehouse, plan)
    db.cdc.run_once()
    same(db)


@needs_mysql
def test_no_room_to_copy_again(db, monkeypatch):
    """Only the table that has to be copied again waits. The others go on. The next run first deletes what a killed run left."""
    db.cdc.init(TABLES)
    plan = state.load(db.settings.warehouse)
    plan.out_of_date["items"] = {"since": time.time(), "why": "a test says so", "failed_at": 0, "error": ""}
    state.save(db.settings.warehouse, plan)
    db.execute("INSERT INTO orders VALUES (1, 1)")
    monkeypatch.setattr(iceberg, "check_room_to_copy", lambda *_: (_ for _ in ()).throw(disk_space.NoRoom("There isn't enough room")))
    db.cdc.run_once()
    plan = state.load(db.settings.warehouse)
    assert "enough room" in plan.out_of_date["items"]["error"] and plan.last_error is None and (1, 1) in copied(db.settings, "orders")
    table = get_catalog(db.settings).load_table((db.settings.namespace, "items"))
    left = Path(iceberg_files.plain(table.location())) / "data" / "killed.parquet"
    left.write_bytes(b"x")
    db.cdc.run_once()
    assert not left.exists() and state.load(db.settings.warehouse).out_of_date
    monkeypatch.undo()
    plan = state.load(db.settings.warehouse)
    plan.out_of_date["items"]["failed_at"] = 0
    state.save(db.settings.warehouse, plan)
    db.cdc.run_once()
    assert not state.load(db.settings.warehouse).out_of_date
    same(db)


def copied_ids(db):
    """The keys in the copy of `big`."""
    with RowCheck(db.settings, "big", targets={"iceberg"}) as check:
        return check.con.execute("SELECT id FROM iceberg.big").fetchall()


@needs_mysql
def test_a_manual_snapshot_while_it_runs(db):
    """It uses what the running process saves. Removing the replication ends that process, and deletes the saved log."""
    db.cdc.init(TABLES, every_s=60)
    thread = running(db.cdc)
    until(lambda: thread.results)
    db.execute("INSERT INTO orders VALUES (1, 1)")
    assert [change.after.values for _, change in CDC(db.settings).pending()] == [["1", "1"]]
    assert CDC(db.settings).snapshot("x").changes == 1
    same(db)
    db.cdc.configure(every_s=0.5)
    CDC(db.settings).drop()
    thread.join(20)
    assert "not set up" in str(thread.error) and not collector.folder(db.settings.warehouse).exists()


@needs_mysql
def test_the_command_line(db, capsys, monkeypatch):
    """Every action says what it did, in words that fit MySQL."""
    for name, value in {**to_environment(db.settings), "PG2LAKE_HOME": str(db.home)}.items():
        monkeypatch.setenv(name, value)

    def run(*arguments):
        """What it prints."""
        main(["cdc", *arguments])
        return capsys.readouterr().out
    assert "✓ binlog: on" in run("check", *TABLES)
    out = run("init", *TABLES, "--log-limit", "3GB")
    assert "Now keep `pg2lake cdc run` running" in out and "Postgres" not in out
    db.execute("INSERT INTO orders VALUES (1, 1)")
    out = run("status")
    assert "3.0 GB they may" in out and "nothing is saved or applied" in out and "slot" not in out and "Postgres" not in out
    assert "✓ orders: 1 change" in run("run", "--once")
    assert "4.0 GB" in run("set", "--log-limit", "4GB") and state.load(db.settings.warehouse).log_limit == 4 << 30
    assert "insert" in run("changes", "orders") and "transaction" not in run("changes", "orders")
    assert "main" in run("list")
    db.execute("SET sql_log_bin = 0"), db.execute("SET sql_log_bin = 1")
    try:
        run("run", "--once")
        assert "⚠ Someone turned logging off" in run("status")
    finally:
        db.execute("TRUNCATE performance_schema.events_statements_summary_by_digest")
    assert "Deleted the changes" in run("drop")


@needs_mysql
def test_a_log_lost_during_the_first_copy(db, monkeypatch):
    """The copy could never be continued, so setup fails, and can be repeated. Another problem of saving can be solved later."""
    def lost(self):
        """MySQL deleted its log."""
        raise collector.LogLost("MySQL deleted its log file")

    with monkeypatch.context() as m:
        m.setattr(collector.Collector, "_collect", lost)
        with pytest.raises(LogBroken, match="While the tables were copied: MySQL deleted its log file"):
            db.cdc.init(TABLES)
    assert state.load(db.settings.warehouse) is None and not replications.active(db.settings)
    db.cdc.init(TABLES, replace=True)
    db.execute("INSERT INTO orders VALUES (1, 1)")
    db.cdc.run_once()
    same(db)


@needs_mysql
def test_set_up_anew_while_a_run_begins(db, monkeypatch):
    """Another process replaces the replication just before this one has its lock: the new one's tables are saved."""
    db.cdc.init(["orders"], every_s=0.1)
    runner = state.runner

    def late(warehouse):
        """The other process is faster."""
        other = CDC(db.settings)
        other.drop(), other.init(["orders", "items"], every_s=0.1, replace=True)
        return runner(warehouse)

    with monkeypatch.context() as m:
        m.setattr(state, "runner", late)
        thread = running(db.cdc)
        until(lambda: thread.results or thread.error)
    db.execute("INSERT INTO items VALUES (1, 1)")
    until(lambda: (1, 1) in copied(db.settings, "items") or thread.error)
    assert thread.error is None
    db.cdc.stop(), thread.join()
    same(db, ["orders", "items"])


@needs_mysql
def test_catching_up_ends_at_its_deadline(db, monkeypatch):
    """Also while it waits for the log to be saved, which can take minutes. What it has applied by then stays."""
    db.cdc.init(["orders"])
    db.execute("INSERT INTO orders VALUES (1001, 1)")
    position = log.current_position(db.connection)[0]
    tell = collector.status

    def behind(warehouse):
        """The collector works, but hasn't got anywhere yet."""
        s = tell(warehouse)
        return replace(s, state=collector.COLLECTING, position=min(s.position, stuck_at), updated=time.time()) if s else s

    stuck_at = state.load(db.settings.warehouse).position
    with monkeypatch.context() as m:
        m.setattr(collector, "status", behind)
        began = time.monotonic()
        with pytest.raises(NotReady):
            db.cdc.catch_up(position, began + 1)
        assert time.monotonic() - began < 5 and not state.load(db.settings.warehouse).last_error
    db.cdc.catch_up(position, time.monotonic() + 60)
    same(db, ["orders"])


@needs_mysql
def test_names_that_differ_only_in_case(db):
    """On this server they are two tables, so emptying one leaves the copy of the other alone."""
    db.execute("SELECT @@lower_case_table_names")
    if db.fetchone()[0] != 0:
        pytest.skip("this server ignores case")
    db.cdc.init(["orders"])
    assert state.load(db.settings.warehouse).any_case is False
    db.execute("CREATE TABLE Orders (id INT)")           # not before: DuckDB can't tell the two apart when it copies
    db.execute("TRUNCATE TABLE Orders")
    db.cdc.run_once()
    assert copied(db.settings, "orders") == rows_of(db, "orders") and len(rows_of(db, "orders")) == 200


@needs_mysql
def test_a_log_that_is_behind_the_copy(db):
    """After a reset, the server's positions begin again below what was already read, although no table got that far."""
    db.cdc.init(["orders"])
    p = state.load(db.settings.warehouse)
    p.position += 1 << 40
    state.save(db.settings.warehouse, p)
    for capture in (db.cdc.run_once, lambda: db.cdc.snapshot("by hand")):
        with pytest.raises(CDCError, match="its log was reset"):
            capture()
    assert state.load(db.settings.warehouse).last_error


@needs_mysql
@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("when", ["before", "after"])
def test_the_history_after_a_crash_while_copying_again(db, monkeypatch, when, empty):
    """The record says that the table was copied again exactly if its new rows are in. An empty table that stays empty gets no new
    version from that."""
    class Killed(BaseException):
        """The process ends."""

    def copy_again():
        """Mark the table."""
        p = state.load(db.settings.warehouse)
        p.out_of_date["orders"] = {"since": 1, "why": "a test", "failed_at": 0, "error": ""}
        state.save(db.settings.warehouse, p)

    if empty:
        db.execute("DELETE FROM orders")
    db.cdc.init(["orders"], copy_again_s=0)
    copy_again()
    db.cdc.run_once()                                    # the first copy of an empty table has a file without rows, this one has none
    assert history.snapshots(db.settings.warehouse)[0].tables["orders"].copied
    version = versions.current(db.settings, "orders")
    copy_again()
    replace_rows = iceberg.replace_rows

    def killed(*args):
        """Right before or after the commit."""
        if when == "after":
            replace_rows(*args)
        raise Killed

    with monkeypatch.context() as m:
        m.setattr(iceberg, "replace_rows", killed)
        with pytest.raises(Killed):
            db.cdc.run_once()
    assert (versions.current(db.settings, "orders") == version) is (empty or when == "before")
    before = len(history.snapshots(db.settings.warehouse))
    p = state.load(db.settings.warehouse)
    p.out_of_date = {}                                   # so that the next run only repairs
    state.save(db.settings.warehouse, p)
    db.cdc.run_once()
    found = history.snapshots(db.settings.warehouse)
    if when == "after":
        assert found[0].status == history.INTERRUPTED and found[0].tables["orders"].copied and not found[0].tables["orders"].replacing
    else:
        assert len(found) == before - 1 and [s.tables["orders"].copied for s in found] == [True, False]
    same(db, ["orders"])


@needs_mysql
def test_a_session_without_backslash_escapes(db):
    """What looks like a comment is a new column there."""
    db.cdc.init(["orders"])
    db.execute("SET SESSION sql_mode = CONCAT(@@sql_mode, ',NO_BACKSLASH_ESCAPES')")
    try:
        db.execute(r"ALTER TABLE orders COMMENT='\', DROP COLUMN v, ADD COLUMN w VARCHAR(10) DEFAULT 'x'")
        db.execute(r"ALTER TABLE orders COMMENT='\', DROP COLUMN w, ADD COLUMN v INT DEFAULT '0'")
    finally:
        db.execute("SET SESSION sql_mode = DEFAULT")
    with pytest.raises(CDCError, match="ALTER TABLE"):
        db.cdc.run_once()


@needs_mysql
def test_a_wrong_password_ends_it(db, monkeypatch):
    """Trying again and again could lock the account."""
    db.cdc.init(TABLES, every_s=0.1)
    db.cdc.settings = replace(db.settings, dsn=build_dsn(db.settings.dsn, "wrong-password", "mysql"))
    assert db.cdc.settings.dsn != db.settings.dsn
    thread = running(db.cdc)
    thread.join(20)
    assert "doesn't let pg2lake in" in str(thread.error)


@needs_mysql
@pytest.mark.skipif(not S3_URL, reason="set PG2LAKE_TEST_S3 to a disposable S3 server")
def test_to_s3(db, monkeypatch):
    """While S3 is away, the changes are saved on this computer, and MySQL can delete its own."""
    db.cdc.init(TABLES, folder=s3_folder(monkeypatch), every_s=0.3)
    apply = iceberg.apply
    away = []
    monkeypatch.setattr(iceberg, "apply", lambda *a, **k: (_ for _ in ()).throw(S3Unavailable("S3 is away")) if away else apply(*a, **k))
    thread = running(db.cdc)
    with Writers(2):
        until(lambda: thread.results)
        away.append(1)
        until(lambda: isinstance(thread.results[-1], S3Unavailable))
        time.sleep(1.2)
        db.execute("FLUSH BINARY LOGS")
    end = log.position(*log.replication.log_end(db.connection))
    until(lambda: collector.status(db.settings.warehouse).position >= end)
    db.execute("FLUSH BINARY LOGS"), db.execute("PURGE BINARY LOGS BEFORE NOW()")
    away.clear()
    until(lambda: state.load(db.settings.warehouse).position >= end)
    db.cdc.stop(), thread.join()
    assert thread.error is None
    same(db)
