"""Sessions that hide their changes from MySQL's log (sql_log_bin = 0): what is seen, and that the user is told when it can't be
(sources/mysql/hidden.py).

The tests with a server need a disposable MySQL, see test_mysql_first_copy.py. They change its statistics, and put them back.
"""

import inspect
import json
import logging
import threading
import time
from contextlib import contextmanager
from dataclasses import asdict
from types import SimpleNamespace

import pytest

pymysql = pytest.importorskip("pymysql")
pytest.importorskip("pymysqlreplication")

from test_mysql_collector import caught_up, ready, until  # noqa: E402, F401  (ready is a fixture)
from test_mysql_first_copy import DB, connection, needs_mysql, own_statistics  # noqa: E402

from pg2lake.cdc import CDC, CDCError, state  # noqa: E402
from pg2lake.cli.main import main  # noqa: E402
from pg2lake.connection.config import make_settings, to_environment  # noqa: E402
from pg2lake.sources.mysql import collector, hidden, replication  # noqa: E402

pytestmark = pytest.mark.filterwarnings("ignore::DeprecationWarning")
MYSQL_AHEAD = 3600                           # its clock and ours differ


# ---------------------------------------------------------------- without a server

@pytest.fixture
def watch(monkeypatch):
    """A Watch that is told what MySQL answers, at a time that the test sets. `answer` is what everything() gives."""
    clock = SimpleNamespace(now=1000.0)
    monkeypatch.setattr(hidden, "time", SimpleNamespace(time=lambda: clock.now, monotonic=lambda: clock.now))
    w = hidden.Watch(None, collector.Status(collector.COLLECTING, 0, 0, 1, 100), since=500, every_s=1)
    w.answer, w.asked = (0, None, ""), []

    def at(now, sessions=0, last=None, blind=""):
        """Look at this time."""
        clock.now, w.answer = now, (sessions, last and (last + MYSQL_AHEAD, last), blind)
        w.look(None)
        return w.status.hidden_at, w.status.hidden_sessions
    monkeypatch.setattr(hidden, "everything", lambda conn: (w.asked.append("all"), w.answer)[1])
    monkeypatch.setattr(hidden, "few_connections", lambda conn: "")
    monkeypatch.setattr(hidden, "open_sessions", lambda conn: (w.asked.append("sessions"), w.answer[0])[1])
    w.at = at
    return w


def test_an_open_session_is_told_when_it_begins_and_ends(watch):
    """The time is what makes it a new warning, so it stays the same while the session is open, however long that is."""
    assert watch.at(1000) == (None, 0) and watch.at(1001, 1) == (1001, 1)
    assert {watch.at(t, 1) for t in range(1002, 2000)} == {(1001, 1)} and watch.at(2000, 2) == (1001, 2)
    assert watch.at(2001) == (2001, 0) and watch.at(2002) == (2001, 0)


def test_many_short_sessions_are_told_every_five_minutes(watch):
    """And the last one isn't forgotten."""
    times = {watch.at(1000 + t, t % 2)[0] for t in range(1, 900)}
    assert len(times) == 3 and max(times) < 1899
    watch.at(1900), watch.close()
    assert (watch.status.hidden_at, watch.status.hidden_sessions) == (1900, 0)


def test_the_statistics_are_read_less_often(watch):
    """They keep what they have, and are larger. What happened before the first copy doesn't matter."""
    assert watch.at(1000, last=499, blind="full") == (None, 0) and watch.status.hidden_blind == "full"
    for t in range(1001, 1300):
        watch.at(t, last=1200)
    assert watch.asked.count("all") == 1 and watch.status.hidden_at is None and watch.status.hidden_blind == "full"
    assert watch.at(1300, last=1200) == (1200, 0) and watch.asked.count("all") == 2 and not watch.status.hidden_blind


def test_without_the_right_nothing_is_asked_every_second(watch):
    """Only again after five minutes, because it can be given meanwhile."""
    watch.at(1000, sessions=None, blind="no right"), watch.at(1001), watch.at(1299)
    assert watch.asked == ["all"] and watch.at(1300, 1) == (1300, 1)


def test_the_same_change_is_told_once(watch):
    """Our clock is a little different each time that MySQL's is translated, and after a restart. Only MySQL's own time says what is new."""
    assert watch.at(1000, last=900) == (900, 0) and watch.status.hidden_seen == 900 + MYSQL_AHEAD
    same = (900 + MYSQL_AHEAD, 930)                                        # translated differently
    watch._see(0, same)
    again = hidden.Watch(None, watch.status, since=500, every_s=1)         # a new process, with the status that was saved
    again._see(0, same)
    assert watch.status.hidden_at == 900 == again.status.hidden_at
    again._see(0, (901 + MYSQL_AHEAD, 931))
    assert again.status.hidden_at == 931


def test_a_change_that_was_not_told_yet_is_not_forgotten(watch):
    """It is told at most every five minutes. If the process is killed before that, the next one finds it again."""
    watch.at(1000, last=900), watch._see(0, (950 + MYSQL_AHEAD, 950))
    assert (watch.status.hidden_at, watch.status.hidden_seen) == (900, 900 + MYSQL_AHEAD)


def test_looking_that_fails(watch, monkeypatch):
    """Whatever the error, it goes on, and the user is told after a minute, not at once. When it works again, the warning is gone."""
    s, waits, answers = watch.status, [], [ZeroDivisionError("a mistake of ours"), pymysql.err.OperationalError(2013, "Lost connection"),
                                           pymysql.err.OperationalError(1226, "too many connections"), None]
    seen = []

    @contextmanager
    def connect(settings, silence_s):
        """Fails as the test says."""
        if error := answers.pop(0):
            raise error
        yield None

    def wait(wait_s=None):
        """Not really. Ends after the look that works."""
        waits.append(wait_s)
        seen.append([w for now in (1030, 1061) for name, w in collector.warnings(s, now).items() if name == "hidden failing"])
        return not answers
    monkeypatch.setattr(hidden.replication, "connect", connect)
    s.hidden_sessions, s.current_at, watch.answer = 3, 1000, (0, None, "")
    monkeypatch.setattr(watch, "_wait", wait)
    watch._run()
    assert waits == [None, 1, 2, hidden.STATISTICS_S, None] and not seen[0] and not seen[-1] and [len(x) for x in seen[1:-1]] == [1, 1, 1]
    assert "ZeroDivisionError: a mistake of ours" in seen[1][0] and "Lost connection" in seen[2][0] and "too many" in seen[3][0]
    assert s.hidden_sessions == 0 and s.hidden_failing is None


def test_answers_that_arrive_in_the_wrong_order(watch, monkeypatch):
    """The collector asks at the same time as the watcher. What an older look found can't replace what a newer one did, for the sessions and
    for the statistics each by itself."""
    old, older = (900 + MYSQL_AHEAD, 900), (800 + MYSQL_AHEAD, 800)
    later = []

    def slowly(conn):
        """Another look begins and ends while this one waits for its answer."""
        if later:
            later.pop()()
        return watch.answer_of_slow
    fast = hidden.everything
    monkeypatch.setattr(hidden, "everything", lambda conn: slowly(conn) if conn == "slow" else fast(conn))

    watch.answer_of_slow = (0, older, "old reason")                        # began first, so all of it is old
    later.append(lambda: watch.at(1000, 2, last=900))
    watch.look("slow", True)
    assert (watch.status.hidden_sessions, watch.status.hidden_seen, watch.status.hidden_blind) == (2, old[0], "")

    watch.answer_of_slow = (0, (950 + MYSQL_AHEAD, 950), "full")           # the newer one only asked for sessions
    later.append(lambda: watch.at(1001, 3))
    watch.look("slow", True)
    assert watch.status.hidden_sessions == 3 and watch._seen == 950 + MYSQL_AHEAD and watch.status.hidden_blind == "full"


def test_the_status_is_not_saved_in_the_middle_of_a_change(watch, tmp_path):
    """MySQL's time of a change without the warning about it: after a restart, it would count as told."""
    half, go_on = threading.Event(), threading.Event()

    class Slow(collector.Status):
        """Stops between the two."""

        def __setattr__(self, name, value):
            """hidden_at is about to be set, or was just set."""
            if name in ("hidden_at", "hidden_seen") and value:
                half.set(), go_on.wait(10)
            super().__setattr__(name, value)
    watch.status = Slow(collector.COLLECTING, 0, 0, 1, 100)
    c = SimpleNamespace(folder=tmp_path, status=watch.status, limit=100, finder=SimpleNamespace(rules=[]), _spool=None, _hidden=watch,
                        _grown=collector.deque())
    looks = threading.Thread(target=watch.at, args=(1000,), kwargs={"last": 900})
    saves = threading.Thread(target=collector.Collector._publish, args=(c, collector.COLLECTING, "", None, False))
    looks.start()
    assert half.wait(10)
    saves.start(), saves.join(0.3)
    assert not (tmp_path / collector.STATUS_FILE).exists()
    go_on.set(), looks.join(10), saves.join(10)
    saved = json.loads((tmp_path / collector.STATUS_FILE).read_text())
    assert (saved["hidden_at"], saved["hidden_seen"]) == (900, 900 + MYSQL_AHEAD)


@pytest.mark.parametrize("length, in_table, name", [(1024, 1024, ""), (64, 64, ""), (1024, 63, "performance_schema_max_digest_length"),
                                                    (16, 1024, "max_digest_length")])
def test_statements_that_are_cut_off(monkeypatch, length, in_table, name):
    """MySQL keeps only the beginning of a statement. Both limits can only be changed with a restart, so its answers are made up. Tried with a real
    one: with 16 it only keeps SET, with 64 all that is needed."""
    def rows(conn, sql):
        """The answers of a server where everything else is fine."""
        return ([(10_000, length)] if "digests_size" in sql else [(in_table,)] if "@@performance_schema_max" in sql else
                [(1, 0)] if "setup_actors" in sql else [])
    monkeypatch.setattr(hidden.replication, "_rows", rows)
    says = hidden._gap(None)
    assert f"({name})" in says and "64 or more" in says if name else not says


def test_the_setting(tmp_path):
    """At least a second, and only where a session can hide something."""
    mysql, postgres = (CDC(make_settings(f"{url}://me@localhost:1/x", kind=kind, home=tmp_path / kind))
                       for kind, url in (("mysql", "mysql"), ("postgres", "postgresql")))
    for wrong in (0, 0.5, -1, float("nan"), float("inf")):
        with pytest.raises(CDCError, match="at least 1 second"):
            mysql.configure(watch_sessions_s=wrong)
    with pytest.raises(CDCError, match="can't hide its changes"):
        postgres.configure(watch_sessions_s=5)
    assert list(inspect.signature(CDC.init).parameters)[-2:] == ["publication", "watch_sessions_s"]      # new options go last: callers may give them in order


# ---------------------------------------------------------------- with a server

@pytest.fixture
def clean(ready):  # noqa: F811
    """The statistics are empty, before and after."""
    with own_statistics(ready):
        yield ready


@contextmanager
def switched_off(db, table, where):
    """A part of the statistics is turned off, and afterwards as it was."""
    db.execute(f"SELECT DISTINCT enabled FROM performance_schema.{table} WHERE {where}")
    (before,), = db.fetchall()
    db.execute(f"UPDATE performance_schema.{table} SET enabled = 'NO' WHERE {where}")
    try:
        yield
    finally:
        db.execute(f"UPDATE performance_schema.{table} SET enabled = '{before}' WHERE {where}")


def found(db):
    """What the setup says about it."""
    return hidden.check(db.connection)


@needs_mysql
@pytest.mark.parametrize("table, where, says", [
    ("setup_consumers", "name = 'statements_digest'", "'statements_digest';"),
    ("setup_consumers", "name = 'global_instrumentation'", "'global_instrumentation';"),
    ("setup_instruments", "name = 'statement/sql/set_option'", "'statement/sql/set_option';"),
    ("setup_actors", "user = '%'", "setup_actors")])
def test_statistics_that_are_turned_off(clean, table, where, says):
    """MySQL then doesn't record the SET, which the first part makes sure of, so the user is told, with a command that helps."""
    assert found(clean).detail == "none seen" and not found(clean).warning
    with switched_off(clean, table, where):
        with connection() as session, session.cursor() as cursor:
            cursor.execute("SET sql_log_bin = 0")
            assert "1 open session" in found(clean).warning             # this doesn't need the statistics
        until(lambda: not hidden.open_sessions(clean.connection))
        assert hidden.last_change(clean.connection) is None
        check = found(clean)
        assert check.ok and "may go unnoticed" in check.warning and says in check.warning and "some may be missed" in check.detail
        if "UPDATE" in check.warning:
            clean.execute(check.warning.split("can run ")[1])
            assert not found(clean).warning
    assert not found(clean).warning


@needs_mysql
def test_full_statistics(clean):
    """A new kind of statement isn't recorded by name. The warning goes away when they are emptied, although MySQL's own counter stays."""
    clean.execute("SELECT @@performance_schema_digests_size")
    for n in range(clean.fetchone()[0] + 50):
        clean.execute(f"SELECT 1 AS c{n}")
    session = connection()
    with session.cursor() as cursor:
        cursor.execute("SET sql_log_bin = 0")
    session.close()
    until(lambda: not hidden.open_sessions(clean.connection))
    assert hidden.last_change(clean.connection) is None and "are full" in found(clean).warning
    c = clean.collect()
    caught_up(clean)
    assert any("are full" in w for w in collector.warnings(c.status, time.time()).values())
    clean.execute(found(clean).warning.split("use them: ")[1])
    assert not found(clean).warning


@needs_mysql
def test_a_login_without_the_right(clean):
    """It is told once, with the command, and that is enough to see everything."""
    clean.execute("DROP USER IF EXISTS pg2lake_blind")
    clean.execute("CREATE USER pg2lake_blind IDENTIFIED BY 'throwaway'")
    try:
        with connection() as conn:
            other = pymysql.connect(host=conn.host, port=conn.port, user="pg2lake_blind", password="throwaway", autocommit=True)
        check = hidden.check(other)
        assert check.detail == "can't be checked" and "GRANT SELECT ON performance_schema.* TO 'pg2lake_blind'@'%';" in check.warning
        clean.execute(check.warning.split("can run ")[1])
        assert hidden.check(other).detail == "none seen"
        other.close()
    finally:
        clean.execute("DROP USER pg2lake_blind")


@needs_mysql
@pytest.mark.parametrize("way", [["SET sql_log_bin = 0"], ["PREPARE s FROM 'SET sql_log_bin = 0'", "EXECUTE s"], ["CALL hide()"]],
                         ids=["plain", "prepared", "procedure"])
def test_a_session_is_seen_within_seconds(clean, way):
    """While it is open, in whatever way it was done: the statistics only have the first one. Also while nothing else happens."""
    clean.execute("CREATE PROCEDURE hide() SET SESSION sql_log_bin = 0")
    c = clean.collect()
    caught_up(clean)
    time.sleep(1.2)                                  # the look when it connected is over
    assert not collector.warnings(c.status, time.time())
    session = connection()
    with session.cursor() as cursor:
        for sql in way:
            cursor.execute(sql)
        began = time.monotonic()
        until(lambda: c.status.hidden_sessions == 1)
        assert time.monotonic() - began < 3 and "now in MySQL, seen since" in " ".join(collector.warnings(c.status, time.time()).values())
    first = c.status.hidden_at
    session.close()
    until(lambda: c.status.hidden_sessions == 0)
    assert c.status.hidden_at == first
    c.stop()
    assert c.status.hidden_at > first and "last at" in " ".join(collector.warnings(c.status, time.time()).values())


@needs_mysql
def test_its_connection_is_lost(clean, monkeypatch):
    """It connects again by itself, and saving the log isn't disturbed."""
    ask, used = hidden.open_sessions, set()

    def asked(conn):
        """Remembers which connections the watcher itself had, not the collector's."""
        if threading.current_thread().name == "pg2lake-mysql-hidden":
            used.add(conn.thread_id())
        return ask(conn)
    monkeypatch.setattr(hidden, "open_sessions", asked)
    c = clean.collect()
    caught_up(clean)

    def mine():
        """Those that are open now."""
        clean.execute("SELECT id FROM information_schema.processlist")
        return {row[0] for row in clean.fetchall()} & used
    until(mine)
    old = mine()
    for number in old:
        clean.execute(f"KILL {number}")
    session = connection()
    with session.cursor() as cursor:
        cursor.execute("SET sql_log_bin = 0")
        until(lambda: c.status.hidden_sessions == 1)
    session.close()
    assert c.alive and c.status.state == collector.COLLECTING
    assert mine() and not mine() & old
    c.stop()
    until(lambda: not mine())


def connections_of(db, user):
    """How many the login has open now."""
    db.execute("SELECT COUNT(*) FROM performance_schema.threads WHERE processlist_user = %s", (user,))
    return db.fetchone()[0]


@pytest.fixture
def few(clean):
    """A login that may have only 2 connections, and the settings with it."""
    clean.execute("DROP USER IF EXISTS pg2lake_few")
    clean.execute("CREATE USER pg2lake_few IDENTIFIED BY 'throwaway' WITH MAX_USER_CONNECTIONS 2")
    clean.execute("GRANT ALL ON *.* TO pg2lake_few")
    with connection() as conn:
        clean.few = make_settings(f"mysql://pg2lake_few:throwaway@{conn.host}:{conn.port}/{DB}", schema=DB, kind="mysql", home=clean.home)
    clean.count = lambda: connections_of(clean, "pg2lake_few")
    yield clean
    for c in clean.running:                          # it would go on trying
        c.stop()
    clean.execute("DROP USER pg2lake_few")


@needs_mysql
def test_a_login_with_few_connections(few, monkeypatch):
    """Looking takes none of its own then, so that another one is free for applying changes. The collector looks when it connects and every
    few minutes, and the user is told. When the limit is raised, it goes back to looking all the time by itself."""
    monkeypatch.setattr(collector, "LOOK_S", 1)
    c = few.collect(settings=few.few)
    caught_up(few)
    until(lambda: few.count() == 1)
    for _ in range(20):                              # the collector's second one is only there for a moment, so one of two tries works
        try:
            with replication.connect(few.few) as conn:
                assert replication._rows(conn, "SELECT 1")
            break
        except pymysql.err.OperationalError:
            time.sleep(0.1)
    else:
        raise AssertionError("no connection is left")
    told = " ".join(collector.warnings(c.status, time.time()).values())
    assert "may have only 2 connections" in told and "8 or more" in told and "can't look as it should" not in told
    session = connection()
    with session.cursor() as cursor:
        cursor.execute("SET sql_log_bin = 0")
        until(lambda: c.status.hidden_sessions == 1)
    session.close()
    few.execute("ALTER USER pg2lake_few WITH MAX_USER_CONNECTIONS 8")
    until(lambda: few.count() >= 2 and "hidden blind" not in collector.warnings(c.status, time.time()))
    assert c.alive and c.status.state == collector.COLLECTING


@needs_mysql
def test_a_login_with_one_connection(few, monkeypatch):
    """Then the collector can't ask again either, and the user is told."""
    monkeypatch.setattr(collector, "LOOK_S", 1)
    few.execute("ALTER USER pg2lake_few WITH MAX_USER_CONNECTIONS 1")
    c = few.collect(settings=few.few)
    until(lambda: c.status.hidden_failing)
    found = collector.warnings(c.status, time.time() + 100)
    assert "max_user_connections" in found["hidden failing"] and c.status.state == collector.COLLECTING


@needs_mysql
def test_few_connections_and_no_room(few, monkeypatch):
    """While the saved log is full, the collector still looks now and then, and says so if it can't."""
    monkeypatch.setattr(collector, "LOOK_S", 0.5), monkeypatch.setattr(collector, "FULL_POLL_S", 0.2)
    c = few.collect(settings=few.few, limit=1)
    until(lambda: getattr(c, "status", None) and c.status.state == collector.FULL)
    session = connection()
    try:
        with session.cursor() as cursor:
            cursor.execute("SET sql_log_bin = 0")
        until(lambda: collector.status(few.settings.warehouse).hidden_sessions == 1)
    finally:                                         # else the next tests would see it
        session.close()
    until(lambda: c.status.hidden_sessions == 0)
    few.execute("ALTER USER pg2lake_few ACCOUNT LOCK")
    until(lambda: "locked" in collector.status(few.settings.warehouse).hidden_error)
    assert c.alive and c.status.state == collector.FULL and "hidden failing" in collector.warnings(c.status, time.time() + 100)


@needs_mysql
@pytest.mark.parametrize("connections", [0, 2])
def test_a_session_during_a_large_transaction(few, monkeypatch, connections):
    """It is told while the transaction is read, not after it, and the transaction isn't taken for complete. Also if only the collector looks,
    because the login may have few connections. A new setting is used at once."""
    clean = few
    monkeypatch.setattr(collector, "LOOK_S", 0.5 if connections else 300)
    c = clean.collect(settings=clean.few if connections else clean.settings)
    caught_up(clean)
    before, saved = collector.status(clean.settings.warehouse), lambda: collector.status(clean.settings.warehouse)
    assert before.hidden_sessions == 0
    take, go_on, within = collector._Reader.take, threading.Event(), threading.Event()

    def slowly(reader, event):
        """Reads the transaction bit by bit until the test has seen enough."""
        take(reader, event)
        if reader.start is not None and reader.written:
            within.set()
            go_on.wait(0.3)
    monkeypatch.setattr(collector._Reader, "take", slowly)
    clean.execute("BEGIN")
    for n in range(200):
        clean.execute("INSERT INTO `no key` SELECT * FROM `no key` LIMIT 1")
    clean.execute("COMMIT")
    session = connection()
    try:
        assert within.wait(20)
        with session.cursor() as cursor:
            cursor.execute("SET sql_log_bin = 0")
        until(lambda: saved().hidden_sessions == 1)
        CDC(clean.settings).configure(watch_sessions_s=7)
        until(lambda: c._hidden.every_s == 7)
        assert saved().position == before.position and saved().state == collector.COLLECTING
    finally:
        go_on.set()
        session.close()
    caught_up(clean)
    assert saved().position > before.position


@needs_mysql
def test_all_connections_are_taken(few, monkeypatch):
    """The limit is high enough, but others use them up: the user is told, and what the collector sees now and then isn't lost."""
    few.execute("ALTER USER pg2lake_few WITH MAX_USER_CONNECTIONS 8")
    with connection() as conn:
        host, port = conn.host, conn.port
    others = [pymysql.connect(host=host, port=port, user="pg2lake_few", password="throwaway") for _ in range(7)]
    try:
        c = few.collect(settings=few.few)
        until(lambda: c.status.state == collector.COLLECTING and c.status.hidden_failing, 40)
        assert "max_user_connections" in collector.warnings(c.status, time.time() + 100)["hidden failing"]
    finally:
        for other in others:
            other.close()


@needs_mysql
def test_a_mistake_does_not_end_the_look(clean, monkeypatch):
    """Its thread used to die without a word, while everything looked fine."""
    c = clean.collect()
    caught_up(clean)
    with monkeypatch.context() as broken:
        broken.setattr(hidden, "open_sessions", lambda conn: 1 / 0)
        until(lambda: c.status.hidden_failing)
        assert "ZeroDivisionError" in collector.warnings(c.status, time.time() + 100)["hidden failing"]
    session = connection()
    with session.cursor() as cursor:
        cursor.execute("SET sql_log_bin = 0")
        until(lambda: c.status.hidden_sessions == 1)
    session.close()
    assert c.status.hidden_failing is None and c.status.state == collector.COLLECTING


@needs_mysql
def test_the_time_of_a_change_is_by_our_clock(clean):
    """MySQL's may be hours ahead or behind, and its time zone doesn't matter."""
    session = connection()
    with session.cursor() as cursor:
        before = time.time()
        cursor.execute("SET sql_log_bin = 0")
        time.sleep(0.2)
        for zone in ("+00:00", "+05:30", "-08:00"):
            cursor.execute(f"SET time_zone = '{zone}'")
            seen, at = hidden.last_change(session)
            assert before - 1 < at < time.time() - 0.1
        cursor.execute(f"SET timestamp = {time.time() + 7200}")            # MySQL's now for this session
        again, at = hidden.last_change(session)
        assert again == seen and abs(before - 7200 - at) < 2
    session.close()


@needs_mysql
def test_a_time_in_the_future_is_corrected(clean):
    """Saved before the clock was put back, or by an older version from MySQL's clock: nothing new would be told until then."""
    c = clean.collect()
    caught_up(clean)
    c.stop()
    c.status.hidden_at = time.time() + 3600
    (clean.folder / collector.STATUS_FILE).write_text(json.dumps(asdict(c.status)))
    c = clean.collect()
    caught_up(clean)
    assert c.status.hidden_at <= time.time()
    session = connection()
    with session.cursor() as cursor:
        before = time.time()
        cursor.execute("SET sql_log_bin = 0")
        until(lambda: c.status.hidden_at > before)
    session.close()


@needs_mysql
def test_the_schedule_tells_it_once(clean, caplog, monkeypatch, capsys):
    """A session that stays open for seconds gives one line, not one each second. The setting can be changed while it runs."""
    for name, value in {**to_environment(clean.settings), "PG2LAKE_HOME": str(clean.home)}.items():
        monkeypatch.setenv(name, value)
    cdc = CDC(clean.settings)
    cdc.configure(every_s=1, watch_sessions_s=3600)
    assert state.load(clean.settings.warehouse).watch_sessions_s == 3600
    runner = threading.Thread(target=cdc.start)
    with caplog.at_level(logging.WARNING):
        runner.start()
        try:
            until(lambda: collector.active(clean.settings.warehouse))
            time.sleep(1.5)
            session = connection()
            with session.cursor() as cursor:
                cursor.execute("SET sql_log_bin = 0")
                time.sleep(2.5)
                assert not [r for r in caplog.records if "sql_log_bin" in r.getMessage()]          # it looks once an hour
                main(["cdc", "set", "--watch-sessions-every", "1s"])
                assert "looking for sessions without logging every 1 second" in capsys.readouterr().out
                until(lambda: any("sql_log_bin" in r.getMessage() for r in caplog.records))
                time.sleep(3)
                assert len([r for r in caplog.records if "sql_log_bin" in r.getMessage()]) == 1
            session.close()
        finally:
            cdc.stop()
            runner.join(60)
    assert not runner.is_alive() and any("last at" in w for w in cdc.status()["warnings"])
