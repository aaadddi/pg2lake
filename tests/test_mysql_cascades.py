"""Child tables that MySQL changes through foreign keys, without logging it before 9.6, are copied again (sources/mysql/cascades.py,
cdc/out_of_date.py). On a server that logs those changes nothing is copied again, and the copies must be right all the same.

The tests with a server need a disposable MySQL, see test_mysql_first_copy.py.
"""

import contextlib
import random
import threading
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

pymysql = pytest.importorskip("pymysql")
pytest.importorskip("pymysqlreplication")

import test_mysql_values as values  # noqa: E402
from parts import rounds  # noqa: E402
from s3_server import URL as S3_URL  # noqa: E402
from s3_server import s3_folder  # noqa: E402
from test_mysql_cdc import nothing_left_running, running  # noqa: E402, F401  (the first is a fixture)
from test_mysql_collector import until  # noqa: E402
from test_mysql_first_copy import DB, connection, database, login, needs_mysql  # noqa: E402

from pg2lake.cdc import CDC, CDCError, change_log, history, iceberg, out_of_date, state, versions  # noqa: E402
from pg2lake.cli.main import main  # noqa: E402
from pg2lake.connection.config import make_settings, to_environment  # noqa: E402
from pg2lake.sources.mysql import binlog, cascades, collector, log, replication, spool  # noqa: E402
from pg2lake.verify.rowcheck import MATCHED, RowCheck  # noqa: E402

pytestmark = pytest.mark.filterwarnings("ignore::DeprecationWarning")


# ---------------------------------------------------------------- without a server

def rule(parent, child, columns=("id",), delete=True, update=False):
    """A foreign key between tables of the database s."""
    return {"parent": ["s", parent], "child": ["s", child], "columns": list(columns), "delete": delete, "update": update}


def test_reading_a_definition():
    """Names with quotes and brackets, another database, several columns, and every kind of action."""
    text = """CREATE TABLE `c` (
  `a` int NOT NULL COMMENT 'CONSTRAINT `x` FOREIGN KEY (`a`) REFERENCES `no` (`id`) ON DELETE CASCADE',
  CONSTRAINT `1` FOREIGN KEY (`a`) REFERENCES `p``q` (`id`) ON DELETE CASCADE,
  CONSTRAINT `2` FOREIGN KEY (`a`, `b)`) REFERENCES `other`.`p (x)` (`k, 1`, `k``2`) ON DELETE SET NULL ON UPDATE CASCADE,
  CONSTRAINT `3` FOREIGN KEY (`a`) REFERENCES `quiet` (`id`) ON DELETE RESTRICT,
  CONSTRAINT `4` FOREIGN KEY (`a`) REFERENCES `ON DELETE CASCADE` (`id`),
  CONSTRAINT `5` FOREIGN KEY (`a`) REFERENCES `c` (`id`) ON UPDATE SET NULL
) ENGINE=InnoDB"""
    found = cascades.of_definition(text, ("s", "c"))
    assert [(r["parent"], r["columns"], r["delete"], r["update"]) for r in found] == [
        (["s", "p`q"], ["id"], True, False), (["other", "p (x)"], ["k, 1", "k`2"], True, True), (["s", "c"], ["id"], False, True)]


def rows_event(kind, flags=1):
    """The start of an event with rows."""
    return binlog.HEADER.pack(0, kind, 1, 40, 100, 0) + bytes(6) + flags.to_bytes(2, "little") + bytes(13)


def test_what_can_change_children():
    """Deleted rows and changed keys, but only where a foreign key acts on that, and not with foreign_key_checks = 0."""
    finder = cascades.Finder([rule("a", "b"), rule("a", "c", ("code",), delete=False, update=True), rule("b", "d"), rule("d", "b")])
    a, names = ("s", "a"), ["id", "code", "x"]
    insert, update, delete = 30, 31, 32
    assert finder.find(a, rows_event(delete)) == ("delete", ()) and finder.find(a, rows_event(insert)) is None
    assert finder.find(a, rows_event(delete, flags=3)) is None and finder.find(("s", "c"), rows_event(delete)) is None
    assert finder.find(a, rows_event(update), names, [(["1", "k", "5"], ["2", "k", "6"])]) is None      # nobody follows id
    hit = finder.find(a, rows_event(update), names, [(["1", "k", "5"], ["1", "k", "6"]), (["1", "k", "5"], ["1", "l", "5"])])
    assert hit == ("update", ("code",))
    assert finder.find(a, rows_event(update, flags=2), names, [(["1", "k", "5"], ["1", "l", "5"])]) is None
    assert finder.reached(a, "delete", ()) == {("s", "b"), ("s", "d")} and finder.reached(a, *hit) == {("s", "c")}


def test_a_note_has_no_values():
    """Only names, and the place of the event it stands for."""
    raw = rows_event(31) + b"secret"
    found = cascades.note(binlog.Event(raw), ("s", "a"), "update", ("code",))
    assert (found.end, found.size, found.kind) == (100, 40, binlog.NOTE) and b"secret" not in found.raw
    assert cascades.read_note(found.raw) == (("s", "a"), "update", ["code"])


def plan(**fields):
    """A plan with two tables."""
    return state.Pipeline(columns={"a": [], "b": []}, types={}, keys={}, **fields)


def test_when_a_table_is_copied_again():
    """At once the first time, then at most once an hour, and 10 minutes after a failure. The first reason is kept."""
    p = plan()
    assert out_of_date.mark(p, {"a": ("x", 100.0)}) == ["a"] and out_of_date.mark(p, {"a": ("y", 200.0)}) == []
    assert p.out_of_date["a"]["why"] == "x" and out_of_date.due(p, 200) == ["a"]
    out_of_date.failed(p, ["a"], "locked.", 200)
    assert out_of_date.due(p, 799) == [] and out_of_date.due(p, 800) == ["a"]
    text, = out_of_date.warnings(p, 300).values()
    assert "x" in text and "failed" in text and "locked. " in text and "once every" not in text
    p.out_of_date, p.copied_at = {}, {"a": 1000.0}
    out_of_date.mark(p, {"a": ("x", 1500.0), "b": ("x", 1500.0)})
    assert out_of_date.due(p, 4599) == ["b"] and out_of_date.due(p, 4600) == ["a", "b"]
    assert "at most once every 1 hour" in out_of_date.warnings(p, 2000)[next(k for k in out_of_date.warnings(p, 2000) if " a " in k)]


def test_postgres_never_needs_it(tmp_path):
    """The setting is refused, without asking the server."""
    with pytest.raises(CDCError, match="never have to be copied again"):
        CDC(make_settings("postgresql://me@localhost:1/x", home=tmp_path)).configure(copy_again_s=5)


# ---------------------------------------------------------------- with a server

@pytest.fixture
def db(tmp_path):
    """The test database. `logged`: does this server log what foreign keys change?"""
    with database("REPEATABLE-READ", tmp_path) as cursor:
        cursor.cdc = CDC(cursor.settings)
        cursor.logged = replication.logs_cascades(cursor.connection)
        yield cursor


def run_sql(db, *statements):
    """Each statement in turn."""
    for sql in statements:
        db.execute(sql)


def same(db, *tables):
    """Every row of the copies is what MySQL has."""
    for table in tables:
        with RowCheck(db.settings, table) as check:
            assert check.check("iceberg")[0] == MATCHED, table


def marks(db):
    """The tables that are marked now."""
    return set(state.load(db.settings.warehouse).out_of_date)


CHAIN = ("CREATE TABLE a (id INT PRIMARY KEY, code INT UNIQUE, x INT)",
         "CREATE TABLE b (id INT PRIMARY KEY, a INT, UNIQUE (a), FOREIGN KEY (a) REFERENCES a (id) ON DELETE CASCADE ON UPDATE CASCADE)",
         "CREATE TABLE c (id INT PRIMARY KEY, b INT, code INT, FOREIGN KEY (b) REFERENCES b (id) ON DELETE CASCADE, "
         "FOREIGN KEY (code) REFERENCES a (code) ON DELETE SET NULL ON UPDATE SET NULL)",
         "CREATE TABLE tree (id INT PRIMARY KEY, up INT, FOREIGN KEY (up) REFERENCES tree (id) ON DELETE CASCADE)",
         "INSERT INTO a VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3), (4, 4, 4)", "INSERT INTO b VALUES (1, 1), (2, 2), (3, 3)",
         "INSERT INTO c VALUES (1, 1, 1), (2, 2, 2), (3, 3, 4)", "INSERT INTO tree VALUES (1, NULL), (2, 1), (3, 2), (4, NULL)")


@needs_mysql
@pytest.mark.parametrize("tables", [["a", "b", "c", "tree"], ["b", "c"], ["c", "tree"]], ids=["all", "without a", "without a and b"])
@pytest.mark.parametrize("sql, reached", [
    ("DELETE FROM a WHERE id = 1", "bc"), ("DELETE FROM b WHERE id = 2", "c"), ("UPDATE a SET id = 9 WHERE id = 1", "bc"),
    ("UPDATE a SET code = 9 WHERE id = 4", "c"), ("REPLACE INTO a VALUES (2, 2, 7)", "bc"), ("DELETE FROM tree WHERE id = 1", "tree"),
    ("DELETE a, b FROM a JOIN b ON b.a = a.id WHERE a.id = 3", "bc"), ("INSERT INTO a VALUES (1, 1, 1) ON DUPLICATE KEY UPDATE id = 8", "bc"),
    ("UPDATE a SET x = 9", ""), ("INSERT INTO a VALUES (7, 7, 7)", ""), ("SET foreign_key_checks = 0; DELETE FROM a", "")])
def test_every_kind(db, tables, sql, reached):
    """The tables below are copied again, and only those, whether or not the parent is replicated."""
    run_sql(db, *CHAIN)
    db.cdc.init(tables)
    run_sql(db, *sql.split("; "))
    done = db.cdc.run_once()
    wanted = set() if db.logged else {t for t in tables if t == reached or reached != "tree" and t in reached}
    assert set(done["copied"]) == wanted and not marks(db)
    same(db, *tables)
    run_sql(db, "SET foreign_key_checks = 1", "INSERT INTO a VALUES (70, 70, 70)", "INSERT INTO b VALUES (70, 70)",
            "INSERT INTO c VALUES (70, 70, 70)")
    assert not db.cdc.run_once()["copied"]                        # and replication goes on from there
    same(db, *tables)


@needs_mysql
def test_a_parent_in_another_database(db):
    """It is watched as well, and called by its full name."""
    run_sql(db, f"DROP DATABASE IF EXISTS {DB}_2", f"CREATE DATABASE {DB}_2", f"CREATE TABLE {DB}_2.`p``q` (id INT PRIMARY KEY)",
            f"CREATE TABLE child (id INT PRIMARY KEY, p INT, FOREIGN KEY (p) REFERENCES {DB}_2.`p``q` (id) ON DELETE CASCADE)",
            f"INSERT INTO {DB}_2.`p``q` VALUES (1), (2)", "INSERT INTO child VALUES (1, 1), (2, 2)")
    try:
        db.cdc.init(["child"])
        p = state.load(db.settings.warehouse)
        run_sql(db, f"DELETE FROM {DB}_2.`p``q` WHERE id = 1")
        db.cdc.run_once()
        same(db, "child")
        assert db.logged or p.cascades[0]["parent"] == [f"{DB}_2", "p`q"]
    finally:
        db.execute("DROP TABLE child"), db.execute(f"DROP DATABASE {DB}_2")


@needs_mysql
def test_only_a_note_is_saved(db):
    """No value of a table that isn't replicated is written to this computer."""
    run_sql(db, "CREATE TABLE a (id INT PRIMARY KEY, secret VARCHAR(50))", "INSERT INTO a VALUES (1, 'hush-hush'), (2, 'hush-hush')",
            "CREATE TABLE b (id INT PRIMARY KEY, a INT, FOREIGN KEY (a) REFERENCES a (id) ON DELETE CASCADE ON UPDATE CASCADE)",
            "INSERT INTO b VALUES (1, 1), (2, 2)")
    db.cdc.init(["b"])
    run_sql(db, "BEGIN", "SAVEPOINT s", "UPDATE a SET id = 5 WHERE id = 1", "DELETE FROM a WHERE id = 2", "COMMIT")
    c = collector.Collector(db.settings, state.load(db.settings.warehouse))
    c.start()
    try:
        end = binlog.position(*replication.log_end(db.connection))
        until(lambda: (s := collector.status(db.settings.warehouse)) and s.position >= end)
    finally:
        c.stop()
    saved = b"".join(path.read_bytes() for path in spool.files(collector.folder(db.settings.warehouse)))
    assert b"hush-hush" not in saved and saved.count(b'"action"') == (0 if db.logged else 2)
    db.cdc.run_once()
    same(db, "b")


@needs_mysql
def test_at_most_once_an_hour(db, capsys, monkeypatch):
    """The second time waits, says so, and follows a changed setting. Other tables are replicated meanwhile."""
    if db.logged:
        pytest.skip("this server logs what foreign keys change")
    run_sql(db, *CHAIN)
    db.cdc.init(["a", "b", "c"])
    run_sql(db, "DELETE FROM a WHERE id = 1")
    assert set(db.cdc.run_once()["copied"]) == {"b", "c"} and not db.cdc.status()["warnings"]
    run_sql(db, "DELETE FROM a WHERE id = 2")
    assert not db.cdc.run_once()["copied"] and marks(db) == {"b", "c"}
    same(db, "a")
    for name, value in to_environment(db.settings).items():
        monkeypatch.setenv(name, value)
    main(["cdc", "status"])
    said = capsys.readouterr().out
    assert "b may be out of date since" in said and "a row was deleted in a" in said and "at most once every 1 hour" in said
    main(["cdc", "set", "--copy-again-every", "0"])
    assert "copied again" in capsys.readouterr().out
    main(["cdc", "run", "--once"])
    assert "b: copied again as a whole, 1 row" in capsys.readouterr().out
    main(["cdc", "history"])
    assert "copied again: b, c" in capsys.readouterr().out
    same(db, "a", "b", "c")


@needs_mysql
def test_a_failure_is_tried_again(db, monkeypatch):
    """While a long transaction uses a table, it can't be locked. The rest goes on, and the reason is shown."""
    if db.logged:
        pytest.skip("this server logs what foreign keys change")
    monkeypatch.setattr("pg2lake.sources.mysql.log.LOCK_WAIT_S", 1)
    run_sql(db, *CHAIN)
    db.cdc.init(["a", "b", "c"])
    run_sql(db, "DELETE FROM a WHERE id = 1")
    other = connection()
    try:
        with other.cursor() as cursor:
            cursor.execute("BEGIN"), cursor.execute("INSERT INTO c VALUES (50, NULL, NULL)")
            assert not db.cdc.run_once()["copied"] and marks(db) == {"b", "c"}
            same(db, "a")
            assert any("long transaction" in w and "failed" in w for w in db.cdc.status()["warnings"])
            cursor.execute("COMMIT")
    finally:
        other.close()
    assert not db.cdc.run_once()["copied"]                        # not before 10 minutes have passed
    monkeypatch.setattr(out_of_date, "RETRY_S", 0)
    assert set(db.cdc.run_once()["copied"]) == {"b", "c"}
    same(db, "a", "b", "c")


@needs_mysql
@pytest.mark.parametrize("where, name, call", [
    (iceberg, "apply", 1), (iceberg, "apply", 2), (iceberg, "apply", 3), (iceberg, "write_snapshots", 1),
    (iceberg, "replace_rows", 1), (iceberg, "replace_rows", 2), (state, "save", 2),
    (state, "save", 3), (state, "save", 4), (state, "save", 5)])
def test_cut_anywhere(db, monkeypatch, where, name, call):
    """A mark is never lost, wherever pg2lake is killed. (KeyboardInterrupt: nothing in between may handle it.)"""
    if db.logged:
        pytest.skip("this server logs what foreign keys change")
    run_sql(db, *CHAIN)
    db.cdc.init(["a", "b", "c"], copy_again_s=0)
    run_sql(db, "DELETE FROM a WHERE id = 1", "INSERT INTO b VALUES (60, 4)", "INSERT INTO c VALUES (60, 60, NULL)")
    real, calls = getattr(where, name), []

    def cut(*args, **options):
        """Fail at the chosen call."""
        calls.append(1)
        if len(calls) == call:
            raise KeyboardInterrupt
        return real(*args, **options)
    with monkeypatch.context() as patch:
        patch.setattr(where, name, cut)
        with pytest.raises(KeyboardInterrupt):
            db.cdc.run_once()
    db.cdc.run_once()
    assert not marks(db)
    same(db, "a", "b", "c")


@needs_mysql
def test_changes_around_the_new_snapshot(db, monkeypatch):
    """A change just before it is in the change log as always. A cascade while the tables are being copied marks them again."""
    if db.logged:
        pytest.skip("this server logs what foreign keys change")
    run_sql(db, *CHAIN)
    db.cdc.init(["b", "c"])
    run_sql(db, "DELETE FROM a WHERE id = 1")
    lock, write = log._locked, iceberg.write_snapshots
    monkeypatch.setattr(log, "_locked", lambda *a: (db.execute("INSERT INTO b VALUES (55, 4)"), lock(*a))[1])
    monkeypatch.setattr(iceberg, "write_snapshots", lambda *a: (write(*a), db.execute("DELETE FROM a WHERE id = 2"))[0])
    assert db.cdc.run_once()["copied"]["b"]["rows"] == 3            # 2, 3 and 55
    monkeypatch.undo()
    assert [c.key for c in change_log.read(db.settings, "b")] == [{"id": "55"}]
    db.cdc.run_once()
    assert marks(db) == {"b", "c"}
    db.cdc.configure(copy_again_s=0)
    db.cdc.run_once()
    same(db, "b", "c")


@needs_mysql
@pytest.mark.parametrize("watched", [False, True], ids=["replicated parent", "other parent"])
def test_a_foreign_key_removed_right_after_it_acted(db, monkeypatch, watched):
    """The delete comes after the position that a run goes up to, and the key is gone when the run looks for it. The next run must
    still know that the key was there."""
    run_sql(db, "CREATE TABLE a (id INT PRIMARY KEY)", "CREATE TABLE b (id INT PRIMARY KEY, a INT, CONSTRAINT k FOREIGN KEY (a) "
            "REFERENCES a (id) ON DELETE CASCADE)", "INSERT INTO a VALUES (1), (2)", "INSERT INTO b VALUES (1, 1), (2, 2)")
    tables = ["b"] if watched else ["a", "b"]
    db.cdc.init(tables, copy_again_s=0)
    db.cdc.run_once()
    ask, left = log.current_position, [1]

    def then_change(conn):
        """The position, and what another session does right after it."""
        found = ask(conn)
        if left:
            left.pop()
            run_sql(db, "DELETE FROM a WHERE id = 1", "ALTER TABLE b DROP FOREIGN KEY k")
        return found

    monkeypatch.setattr(log, "current_position", then_change)
    db.cdc.run_once()
    assert not left
    db.cdc.run_once()
    same(db, *tables)
    db.cdc.run_once()
    assert state.load(db.settings.warehouse).cascades == [] and not marks(db)


@needs_mysql
def test_a_one_phase_xa_transaction_marks_the_children(db):
    """It is logged in another form than an ordinary one."""
    run_sql(db, "CREATE TABLE a (id INT PRIMARY KEY)", "CREATE TABLE b (id INT PRIMARY KEY, a INT, FOREIGN KEY (a) REFERENCES a (id) "
            "ON DELETE CASCADE)", "INSERT INTO a VALUES (1), (2)", "INSERT INTO b VALUES (1, 1), (2, 2)")
    db.cdc.init(["a", "b"], copy_again_s=0)
    run_sql(db, "XA START 'x'", "DELETE FROM a WHERE id = 1", "XA END 'x'", "XA COMMIT 'x' ONE PHASE")
    assert ("b" in db.cdc.run_once()["copied"]) != db.logged
    same(db, "a", "b")


@needs_mysql
def test_names_with_line_breaks(db):
    """MySQL writes them as they are, so a definition can go over several lines."""
    run_sql(db, "CREATE TABLE `a\nx` (`i\nd` INT PRIMARY KEY)",
            "CREATE TABLE b (id INT PRIMARY KEY, `a\n2` INT, CONSTRAINT `k\n1` FOREIGN KEY (`a\n2`) REFERENCES `a\nx` (`i\nd`) ON DELETE CASCADE)")
    db.execute("SHOW CREATE TABLE b")
    assert "`k\n1`" in db.fetchone()[1]
    with log.connect(db.settings) as conn:
        assert cascades.read(conn, DB, ["b"])[0] == [
            {"parent": [DB, "a\nx"], "child": [DB, "b"], "columns": ["i\nd"], "delete": True, "update": False}]


@needs_mysql
def test_a_server_that_writes_definitions_differently(db, monkeypatch):
    """With ANSI_QUOTES names are in double quotes, and without sql_quote_show_create in none. The keys must be found all the same."""
    run_sql(db, "CREATE TABLE a (id INT PRIMARY KEY)", "CREATE TABLE b (id INT PRIMARY KEY, a INT, FOREIGN KEY (a) REFERENCES a (id) "
            "ON DELETE CASCADE)")
    connect = pymysql.connect

    def connect_there(*args, init_command=None, **options):
        """A new session begins with the server's settings, and then runs its first command. Only this session gets them, not the server."""
        conn = connect(*args, **options)
        with conn.cursor() as cursor:
            cursor.execute("SET SESSION sql_mode = 'ANSI,NO_BACKSLASH_ESCAPES', SESSION sql_quote_show_create = 0")
            cursor.execute(f"SHOW CREATE TABLE {DB}.b")
            assert "`" not in cursor.fetchone()[1]
            if init_command:
                cursor.execute(init_command)
        return conn
    monkeypatch.setattr(pymysql, "connect", connect_there)
    with log.connect(db.settings) as conn:
        assert [r["parent"] for r in cascades.read(conn, DB, ["b"])[0]] == [[DB, "a"]]


@needs_mysql
@pytest.mark.parametrize("sql", ["DELETE FROM a WHERE v = 'secret'", "DELETE FROM a WHERE v = 'secret' OR v = 'b secret'",
                                 "DELETE FROM a WHERE v = 'b' OR v = 'secret'",
                                 "DELETE x FROM a AS x JOIN b ON b.a = x.id WHERE x.v = 'secret'"])
def test_a_statement_that_changes_a_parent_that_is_not_replicated(db, sql):
    """A session can log statements instead of rows. The child is copied again, and the statement's values are saved nowhere."""
    if db.logged:
        pytest.skip("this server has no rules to follow: issue 96")
    run_sql(db, "CREATE TABLE a (id INT PRIMARY KEY, v VARCHAR(20))", "CREATE TABLE b (id INT PRIMARY KEY, a INT, FOREIGN KEY (a) "
            "REFERENCES a (id) ON DELETE CASCADE)", "INSERT INTO a VALUES (1, 'secret'), (2, 'x')", "INSERT INTO b VALUES (1, 1), (2, 2)")
    db.cdc.init(["b"], copy_again_s=0)
    db.cdc.run_once()
    db.execute("SET SESSION binlog_format = 'STATEMENT'")
    try:
        run_sql(db, sql)
    finally:
        db.execute("SET SESSION binlog_format = 'ROW'")
    confirm, seen = log.confirm, []

    def look(*args):
        """What was saved, before it is deleted."""
        seen.extend(p.read_bytes() for p in spool.files(collector.folder(db.settings.warehouse)))
        return confirm(*args)

    log.confirm = look
    try:
        assert "b" in db.cdc.run_once()["copied"]
    finally:
        log.confirm = confirm
    assert seen and not any(b"secret" in data for data in seen)
    same(db, "b")


def test_a_new_copy_waits_for_the_same_foreign_keys(tmp_path, monkeypatch):
    """The collector may watch the right table, but not know yet that changed keys in it matter, too. Nothing is copied before."""
    old = [{"parent": ["shop", "a"], "child": ["shop", "b"], "columns": ["id"], "delete": True, "update": False}]
    plan = SimpleNamespace(tables=["b"], cascades=[{**old[0], "update": True}])
    monkeypatch.setattr(log, "WATCH_S", 0.2)
    monkeypatch.setattr(log, "_snapshot", lambda *_: contextlib.nullcontext("copied"))
    for rules, ready in ((old, False), (plan.cascades, True)):
        said = collector.Status(collector.COLLECTING, 0, 0, 1, 1, rules=cascades.version(rules))
        monkeypatch.setattr(collector, "status", lambda warehouse, said=said: said)
        with contextlib.nullcontext() if ready else pytest.raises(ValueError, match="isn't being saved"):
            with log.new_snapshot(SimpleNamespace(warehouse=tmp_path, schema="shop"), None, plan, ["b"]) as found:
                assert ready and found == "copied"


@needs_mysql
def test_a_new_copy_that_fails_leaves_no_files(db, monkeypatch):
    """It is tried again every ten minutes, and each time could leave most of a table behind."""
    db.cdc.init(["orders"])
    tbl = iceberg.get_catalog(db.settings).load_table((db.settings.namespace, "orders"))
    folder = Path(tbl.location().removeprefix("file://")) / "data"
    before = sorted(folder.rglob("*.parquet"))
    write, calls = iceberg._write_files, []

    def second_fails(*args):
        """The disk is full."""
        calls.append(1)
        if len(calls) == 2:
            assert sorted(folder.rglob("*.parquet")) != before
            raise OSError("disk full")
        return write(*args)

    source = before[0]
    monkeypatch.setattr(iceberg, "_write_files", second_fails)
    monkeypatch.setattr(iceberg.formats, "parquet_files", lambda _: [source, source])
    with pytest.raises(OSError, match="disk full"):
        iceberg.replace_rows(db.settings, "orders", db.home, 1 << 40 | 4, "mark")
    assert sorted(folder.rglob("*.parquet")) == before


@needs_mysql
def test_a_foreign_key_added_later(db):
    """Its parent wasn't watched before, so the table is copied again to be sure. From then on it is watched."""
    run_sql(db, "CREATE TABLE a (id INT PRIMARY KEY)", "CREATE TABLE b (id INT PRIMARY KEY, a INT)", "INSERT INTO a VALUES (1), (2), (3)",
            "INSERT INTO b VALUES (1, 1), (2, 2), (3, 3)")
    db.cdc.init(["b"], every_s=0.2, copy_again_s=0)
    thread = running(db.cdc)
    until(lambda: thread.results)
    run_sql(db, "ALTER TABLE b ADD CONSTRAINT k FOREIGN KEY (a) REFERENCES a (id) ON DELETE CASCADE", "DELETE FROM a WHERE id = 1")
    if not db.logged:
        until(lambda: any("b" in r["copied"] for r in thread.results))
        until(lambda: collector.status(db.settings.warehouse).rules == cascades.version(state.load(db.settings.warehouse).cascades))
        before = len(thread.results)
        run_sql(db, "DELETE FROM a WHERE id = 2")
        until(lambda: any("b" in r["copied"] for r in thread.results[before:]))
    run_sql(db, "DELETE FROM a WHERE id = 3", "ALTER TABLE b DROP FOREIGN KEY k")          # gone before the next round
    end = binlog.position(*replication.log_end(db.connection))
    until(lambda: state.load(db.settings.warehouse).position >= end)
    db.cdc.stop(), thread.join()
    assert thread.error is None and not marks(db)
    same(db, "b")
    db.cdc.run_once()
    assert state.load(db.settings.warehouse).cascades == []


@needs_mysql
def test_a_foreign_key_replaced_by_another(db):
    """What the old one did before is not forgotten."""
    if db.logged:
        pytest.skip("this server logs what foreign keys change")
    run_sql(db, "CREATE TABLE a (id INT PRIMARY KEY)", "INSERT INTO a VALUES (1), (2)",
            "CREATE TABLE b (id INT PRIMARY KEY, a INT, CONSTRAINT k FOREIGN KEY (a) REFERENCES a (id) ON DELETE CASCADE)",
            "INSERT INTO b VALUES (1, 1), (2, 2)")
    db.cdc.init(["a", "b"])
    run_sql(db, "DELETE FROM a WHERE id = 1", "ALTER TABLE b DROP FOREIGN KEY k",
            "ALTER TABLE b ADD CONSTRAINT k2 FOREIGN KEY (id) REFERENCES a (id) ON UPDATE CASCADE")
    assert "b" in db.cdc.run_once()["copied"]
    same(db, "a", "b")


@needs_mysql
def test_a_foreign_key_added_during_the_copy(db, monkeypatch):
    """Its parent isn't watched yet, so the table stays marked although it was just copied."""
    if db.logged:
        pytest.skip("this server logs what foreign keys change")
    run_sql(db, *CHAIN, "CREATE TABLE z (id INT PRIMARY KEY)", "INSERT INTO z VALUES (1), (2), (3)")
    db.cdc.init(["b"], copy_again_s=0)
    look, looks = db.cdc._look_for_unlogged, []

    def add_key(*args):
        """After the rows were read: until then MySQL makes ALTER TABLE wait."""
        looks.append(1)
        if len(looks) == 2:
            run_sql(db, "ALTER TABLE b ADD CONSTRAINT k FOREIGN KEY (id) REFERENCES z (id) ON DELETE CASCADE", "DELETE FROM z WHERE id = 3")
        return look(*args)
    monkeypatch.setattr(db.cdc, "_look_for_unlogged", add_key)
    run_sql(db, "DELETE FROM a WHERE id = 1")
    db.cdc.run_once()
    assert marks(db) == {"b"}
    db.cdc.run_once()
    assert not marks(db)
    same(db, "b")


@needs_mysql
def test_without_a_primary_key(db):
    """While such a copy is out of date, changed rows may not be found in it. That is no error then."""
    run_sql(db, "CREATE TABLE a (id INT PRIMARY KEY)", "INSERT INTO a VALUES (1), (2), (3)",
            "CREATE TABLE b (n INT, a INT, FOREIGN KEY (a) REFERENCES a (id) ON DELETE SET NULL)", "INSERT INTO b VALUES (1, 1), (2, 2), (3, 3)")
    db.cdc.init(["b"])
    run_sql(db, "DELETE FROM a WHERE id = 1")
    db.cdc.run_once()
    run_sql(db, "DELETE FROM a WHERE id = 2", "UPDATE b SET n = 20 WHERE n = 2")
    db.cdc.run_once()
    run_sql(db, "DELETE FROM b WHERE n = 20")
    db.cdc.run_once()
    db.cdc.configure(copy_again_s=0)
    db.cdc.run_once()
    same(db, "b")


@needs_mysql
def test_earlier_versions_stay(db):
    """A manual snapshot can still be opened, and the record says which tables were copied again."""
    run_sql(db, *CHAIN)
    db.cdc.init(["a", "b"])
    kept = db.cdc.snapshot("before")
    run_sql(db, "DELETE FROM a WHERE id = 1")
    run = db.cdc.run_once()
    newest = history.snapshot(db.settings.warehouse, run["snapshot_id"])
    assert newest.tables["b"].copied is not db.logged and not newest.tables["a"].copied and newest.tables["b"].rows == 2
    assert kept.tables["b"].rows == 3 and versions.current(db.settings, "b")[0] != kept.tables["b"].version
    tbl = iceberg.get_catalog(db.settings).load_table((db.settings.namespace, "b"))
    assert tbl.scan(snapshot_id=kept.tables["b"].version).to_arrow().num_rows == 3


@needs_mysql
def test_every_type_is_copied_again(db):
    """The new rows have the types that the table was made with."""
    names = [f"c{i}" for i in range(len(values.TYPES))]
    run_sql(db, "SET sql_mode = '', time_zone = '+00:00'", "CREATE TABLE a (id INT PRIMARY KEY)", "INSERT INTO a VALUES (1), (2)",
            f"CREATE TABLE every (id INT PRIMARY KEY, a INT, {', '.join(f'{n} {t}' for n, t in zip(names, values.TYPES))}, "
            "FOREIGN KEY (a) REFERENCES a (id) ON DELETE CASCADE) CHARACTER SET utf8mb4")
    for i in range(200):
        row = [None if values.R.random() < 0.05 else make() for make in values.TYPES.values()]
        db.execute(f"INSERT INTO every (id, a, {', '.join(names)}) VALUES (%s, %s{', %s' * len(names)})", [i, i % 2 + 1, *row])
    db.cdc.init(["every"])
    run_sql(db, "DELETE FROM a WHERE id = 1")
    assert bool(db.cdc.run_once()["copied"]) is not db.logged
    same(db, "every")
    run_sql(db, "UPDATE every SET id = id + 1000")                 # changes find the new rows
    db.cdc.run_once()
    same(db, "every")


@needs_mysql
def test_a_login_that_may_not_see_a_parent(db):
    """Setup says that what is above that table isn't noticed."""
    if db.logged:
        pytest.skip("this server logs what foreign keys change")
    name = f"pg2lake_{uuid.uuid4().hex[:12]}"                      # others may use this server, too
    run_sql(db, *CHAIN, f"CREATE USER {name}")
    try:
        run_sql(db, f"GRANT SELECT ON {DB}.c TO {name}")
        parts = {**login(), "user": name, "password": ""}
        with pymysql.connect(**parts, autocommit=True) as limited:
            rules, hidden = cascades.read(limited, DB, ["c"])
            found = replication._check_table(limited, DB, "c", False, "8")
        assert {tuple(r["parent"]) for r in rules} == {(DB, "a"), (DB, "b")} and hidden == ["a", "b"]
        assert found.ok and "may not look at a, b" in found.warning
    finally:
        db.execute(f"DROP USER {name}")


@needs_mysql
@pytest.mark.skipif(not S3_URL, reason="set PG2LAKE_TEST_S3 to a disposable S3 server")
def test_in_s3(db, monkeypatch):
    """The new rows go to where the table is."""
    run_sql(db, *CHAIN)
    db.cdc.init(["a", "b", "c"], folder=s3_folder(monkeypatch))
    run_sql(db, "DELETE FROM a WHERE id = 1")
    assert set(db.cdc.run_once()["copied"]) == (set() if db.logged else {"b", "c"})
    same(db, "a", "b", "c")


GRAPH = ("CREATE TABLE g1 (id INT PRIMARY KEY, code INT UNIQUE, v INT)",
         "CREATE TABLE g2 (id INT PRIMARY KEY, p INT, code INT, v INT, FOREIGN KEY (p) REFERENCES g1 (id) ON DELETE CASCADE ON UPDATE CASCADE, "
         "FOREIGN KEY (code) REFERENCES g1 (code) ON DELETE SET NULL ON UPDATE CASCADE)",
         "CREATE TABLE g3 (id INT PRIMARY KEY, p INT, up INT, v INT, FOREIGN KEY (p) REFERENCES g2 (id) ON DELETE CASCADE ON UPDATE CASCADE, "
         "FOREIGN KEY (up) REFERENCES g3 (id) ON DELETE CASCADE)",
         "CREATE TABLE g4 (n INT, p INT, FOREIGN KEY (p) REFERENCES g3 (id) ON DELETE SET NULL ON UPDATE CASCADE)")


WRITES = ("INSERT IGNORE INTO g1 VALUES (%s, %s, 0)", "REPLACE INTO g1 VALUES (%s, %s, 1)", "INSERT IGNORE INTO g2 VALUES (%s, %s, %s, 0)",
          "INSERT IGNORE INTO g3 VALUES (%s, %s, NULL, 0)", "INSERT IGNORE INTO g3 VALUES (%s, %s, %s, 0)", "INSERT IGNORE INTO g4 VALUES (%s, %s)",
          "DELETE FROM g1 WHERE id = %s", "DELETE FROM g2 WHERE id = %s", "DELETE FROM g3 WHERE id = %s", "UPDATE IGNORE g1 SET id = %s WHERE id = %s",
          "UPDATE IGNORE g1 SET code = %s WHERE id = %s", "UPDATE IGNORE g2 SET id = %s WHERE id = %s", "UPDATE g2 SET v = v + 1 WHERE id = %s",
          "UPDATE g4 SET n = n + 1 WHERE n = %s", "DELETE FROM g4 WHERE n = %s LIMIT 1")


def write_at_random(seed, stop, errors, left=10**9):
    """Changes to all four tables until `stop` is set or `left` transactions are done, some undone and some with the checks turned off."""
    r, conn = random.Random(seed), connection()
    pick = lambda: r.randrange(60)  # noqa: E731
    try:
        with conn.cursor() as c:
            while not stop.is_set() and (left := left - 1) >= 0:
                try:
                    c.execute(f"SET foreign_key_checks = {int(r.random() > 0.05)}")
                    c.execute("BEGIN")
                    for _ in range(r.randrange(1, 4)):
                        sql = r.choice(WRITES)
                        c.execute(sql, [pick() for _ in range(sql.count("%s"))])
                    c.execute("ROLLBACK" if r.random() < 0.1 else "COMMIT")
                except (pymysql.err.OperationalError, pymysql.err.IntegrityError) as error:
                    if error.args[0] not in (1213, 1205, 1062, 1451, 1452, 1761):
                        raise
                    conn.rollback()
    except Exception as error:
        errors.append(error)
    finally:
        conn.close()


@needs_mysql
@pytest.mark.parametrize("tables", [["g1", "g2", "g3", "g4"], ["g2", "g4"], ["g3"]], ids=["all", "every second", "one"])
def test_random_rounds(db, tables):
    """A few random transactions, then every row is compared, again and again: a missed change can't be hidden by a later copy."""
    run_sql(db, *GRAPH, "INSERT INTO g1 SELECT v, v, 0 FROM orders WHERE v < 60")
    write_at_random(0, threading.Event(), [], 150)
    db.cdc.init(tables, every_s=0.1, copy_again_s=0)
    thread, errors = running(db.cdc), []
    for seed in range(1, rounds(25, 10) + 1):
        write_at_random(seed, threading.Event(), errors, 1 + seed % 4)
        end = binlog.position(*replication.log_end(db.connection))
        until(lambda: not thread.is_alive() or state.load(db.settings.warehouse).position >= end and not marks(db), 40)
        assert thread.error is None and not errors, seed
        same(db, *tables)
    db.cdc.stop(), thread.join()


@needs_mysql
def test_random_writes(db, monkeypatch, tables=("g1", "g2", "g3", "g4")):
    """Four sessions write to tables in a chain, while the copies are made again and again."""
    monkeypatch.setattr(out_of_date, "RETRY_S", 1)         # on a slow computer, the tables can be too busy to be locked
    run_sql(db, *GRAPH, "INSERT INTO g1 SELECT v, v, 0 FROM orders WHERE v < 60")
    stop, errors = threading.Event(), []
    writers = [threading.Thread(target=write_at_random, args=(seed, stop, errors)) for seed in range(4)]
    for w in writers:
        w.start()
    try:
        db.cdc.init(tables, every_s=0.1, copy_again_s=0.5)
        thread = running(db.cdc)
        time.sleep(8)
    finally:
        stop.set()
        for w in writers:
            w.join()
    end = binlog.position(*replication.log_end(db.connection))
    until(lambda: not thread.is_alive() or state.load(db.settings.warehouse).position >= end and not marks(db), 40)
    db.cdc.stop(), thread.join()
    assert thread.error is None and not errors
    copies = sum(len(r["copied"]) for r in thread.results if isinstance(r, dict))
    assert copies == 0 if db.logged else copies > 3
    same(db, *tables)
