"""Saving MySQL's binlog (sources/mysql/collector.py): what is saved is complete, whatever happens meanwhile.

The tests with a server need a disposable MySQL, see test_mysql_first_copy.py. They purge and reset its log.
"""

import json
import os
import random
import signal
import socket
import subprocess
import sys
import threading
import time
from collections import Counter
from dataclasses import replace

import pytest

pymysql = pytest.importorskip("pymysql")
pytest.importorskip("pymysqlreplication")

from parts import rounds  # noqa: E402
from test_mysql_first_copy import (  # noqa: E402
    DB,
    TABLES,
    URL,
    Writers,
    connection,
    copied,
    database,
    login,
    needs_mysql,
    rows_of,
)

from pg2lake.cdc import CDC, state  # noqa: E402
from pg2lake.sources.mysql import binlog, collector, replication, row_values, spool  # noqa: E402
from pg2lake.sources.mysql.collector import COLLECTING, CONNECTING, FULL, STOPPED, Collector, LogLost, NeedsHelp  # noqa: E402

pytestmark = pytest.mark.filterwarnings("ignore::DeprecationWarning")


# ---------------------------------------------------------------- the saved files, without a server

HEADER = spool.Head("server", "binlog", 100, 100, 1, "00")


def filled(folder, count=5):
    """A spool with some transactions of two events: the n-th ends at 100 + 10 n."""
    s = spool.Spool(folder, 100)
    s.new_file(HEADER)
    for n in range(1, count + 1):
        s.add(b"first %d" % n), s.add(b"second %d" % n)
        s.commit(100 + 10 * n - 1, 100 + 10 * n, 100 + 10 * n, n)
    s.flush()
    return s


def read(folder, after=100):
    """(Head, event) for each saved event, and (Head, End) after each transaction."""
    for head, end, events in spool.transactions(folder, after):
        yield from ((head, raw) for raw in events)
        yield head, end


def ends(folder, after=100):
    """Where the transactions that can be read end."""
    return [item.end for _, item in read(folder, after) if isinstance(item, spool.End)]


def test_every_place_a_crash_can_cut_the_file(tmp_path):
    """Whatever is left of the last file, exactly the complete transactions count."""
    filled(tmp_path / "all").close()
    whole = spool.files(tmp_path / "all")[0].read_bytes()
    seen = set()
    for length in range(len(whole) + 1):
        folder = tmp_path / str(length)
        folder.mkdir()
        (folder / f"{100:020d}.binlog").write_bytes(whole[:length] + b"\0" * (length % 3))      # zeros: a power cut
        s = spool.Spool(folder, 100)
        assert ends(folder) == list(range(110, s.position + 1, 10))
        seen.add(s.position)
        if s.head is None:
            s.new_file(HEADER)
        s.add(b"again"), s.commit(s.position + 9, s.position + 10, s.position + 10, 1), s.flush(), s.close()
        assert spool.Spool(folder, 100).position == s.position and ends(folder)[-1] == s.position
    assert seen == {100, 110, 120, 130, 140, 150}


def test_reading_from_a_place(tmp_path):
    """Transactions that a copy has are left out, and one that isn't complete is never seen."""
    s = filled(tmp_path)
    s.add(b"not complete"), s._file.flush()
    assert ends(tmp_path) == [110, 120, 130, 140, 150] and ends(tmp_path, 130) == [140, 150] and ends(tmp_path, 150) == []
    assert [i for _, i in read(tmp_path, 140) if isinstance(i, bytes)] == [b"first 5", b"second 5"]
    s.discard()
    s.skip(170, 170), s.flush(9)
    assert ends(tmp_path, 150) == [170] and s.saved == 170
    s.close()


def test_damage_is_found(tmp_path):
    """One changed bit, or a file that is gone: everything from there is read again, never skipped."""
    s = filled(tmp_path)
    s.new_file(replace(HEADER, previous=150, start=150))
    s.add(b"later"), s.commit(159, 160, 160, 1), s.close()
    s = spool.Spool(tmp_path, 100)
    s.new_file(replace(HEADER, previous=160, start=160))
    s.add(b"last"), s.commit(169, 170, 170, 1), s.close()
    first, second, _ = spool.files(tmp_path)
    kept = {p: p.read_bytes() for p in spool.files(tmp_path)}
    changed = bytearray(kept[first])
    changed[changed.index(b"second 3")] ^= 1
    first.write_bytes(changed)
    with pytest.raises(ValueError, match="damaged"):
        list(read(tmp_path))
    assert spool.Spool(tmp_path, 100).position == 120 and spool.files(tmp_path) == [first]
    for path, data in kept.items():
        path.write_bytes(data)
    second.unlink()
    assert spool.Spool(tmp_path, 100).position == 150


def test_a_damaged_end_is_never_taken_for_an_empty_transaction(tmp_path):
    """An END with another commit position would say that nothing about our tables is in it. One whose length is wrong would end the
    reading early, before the place that was said to be saved."""
    filled(tmp_path).close()
    path = spool.files(tmp_path)[0]
    whole = path.read_bytes()
    with path.open("rb") as file:
        stops = [at for kind, _, at in spool._records(file) if kind == spool.END]
    size = spool._END.size
    changed = bytearray(whole)
    changed[stops[2] - size + 8:stops[2] - size + 16] = changed[stops[2] - size + 16:stops[2] - size + 24]
    longer = bytearray(whole)
    longer[stops[2] - size - spool._RECORD.size + 1 + 3] ^= 0x7F
    for data in (changed, longer, whole[:stops[2]]):
        path.write_bytes(data)
        with pytest.raises(ValueError, match="damaged"):
            for _, _, _ in spool.transactions(tmp_path, 100, 150):
                pass
    path.write_bytes(whole)
    assert [end.end for _, end, _ in spool.transactions(tmp_path, 100, 150)] == [110, 120, 130, 140, 150]
    assert [end.end for _, end, _ in spool.transactions(tmp_path, 100, 135)] == [110, 120, 130]


def test_damage_that_hides_a_transaction(tmp_path):
    """The wrong length of an event leads past the END of its transaction to a later one, or to the end of the file."""
    s = filled(tmp_path)
    s.skip(155, 155), s.flush(9)                             # an END without events, which would hide what is missing
    s.new_file(replace(HEADER, previous=155, start=155))
    s.add(b"later"), s.commit(159, 160, 160, 1), s.close()
    first = spool.files(tmp_path)[0]
    whole = first.read_bytes()
    with first.open("rb") as file:
        records = [(kind, at) for kind, _, at in spool._records(file)]
    stops = [at for kind, at in records if kind == spool.END]
    last_event = records[[at for _, at in records].index(stops[-3]) + 1][1]             # the first event of the last transaction
    begin = stops[-3]
    assert last_event < stops[-2]
    for wrong in (stops[-2] - begin - spool._RECORD.size, len(whole)):                  # to the empty END, or beyond the file
        data = bytearray(whole)
        data[begin + 1:begin + 5] = wrong.to_bytes(4, "little")
        first.write_bytes(data)
        with pytest.raises(ValueError, match="damaged"):
            for _, end, events in spool.transactions(tmp_path, 100, 160):
                if end.commit != end.end:                    # as messages.read does
                    list(events)
    first.write_bytes(whole)
    assert [end.end for _, end, _ in spool.transactions(tmp_path, 100, 160)] == [110, 120, 130, 140, 150, 155, 160]


def test_a_file_that_is_gone(tmp_path):
    """The first one, which nothing before it can tell. Reading stops, and the next collector asks MySQL for that part again."""
    s = filled(tmp_path)
    s.new_file(replace(HEADER, previous=150, start=150))
    s.add(b"later"), s.commit(159, 160, 160, 1), s.close()
    first, second = spool.files(tmp_path)
    whole = first.read_bytes()
    assert ends(tmp_path, 150) == [160]
    first.unlink()
    for stop in (None, 160, 140):                           # 140: it was in the file that is gone
        with pytest.raises(ValueError, match="damaged"):
            list(spool.transactions(tmp_path, 100, stop))
    assert ends(tmp_path, 150) == [160] and spool.Spool(tmp_path, 150).position == 160
    assert spool.Spool(tmp_path, 100).position == 100 and spool.files(tmp_path) == []

    first.write_bytes(whole[:-1])                            # the end of the first one is cut off, and the second one isn't needed
    second.write_bytes(b"")
    with pytest.raises(ValueError, match="damaged"):
        list(spool.transactions(tmp_path, 100, 150))


def test_applied_files_are_deleted(tmp_path):
    """Only those that every copy is past, and never the newest."""
    s = filled(tmp_path)
    for start in (150, 160):
        s.new_file(replace(HEADER, previous=start, start=start))
        s.add(b"x"), s.commit(start + 9, start + 10, start + 10, 1), s.flush()
    spool.delete_before(tmp_path, 149)
    assert len(spool.files(tmp_path)) == 3
    spool.delete_before(tmp_path, 159)
    assert ends(tmp_path, 150) == [160, 170]
    spool.delete_before(tmp_path, 10**6)
    s.close()
    assert ends(tmp_path, 160) == [170] and spool.Spool(tmp_path, 170).head.start == 160


@pytest.mark.skipif(os.name != "posix", reason="file rights")
def test_only_the_user_can_read_it(tmp_path):
    """The files hold rows."""
    filled(tmp_path / "s").close()
    assert (tmp_path / "s").stat().st_mode & 0o777 == 0o700 and spool.files(tmp_path / "s")[0].stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize("sql, expected", [
    ("ALTER TABLE orders ADD c INT", True), ("alter table `ORDERS` add c int", True), ("TRUNCATE other.items", True),
    ("RENAME TABLE a TO `it``s`", True), ("DROP DATABASE shop", True), ("CREATE TABLE unrelated (id INT)", False),
    ("CREATE USER orders@h IDENTIFIED WITH x AS 'hash'", False), ("GRANT SELECT ON shop.orders TO u", False)])
def test_which_statements_are_kept(sql, expected):
    """Those that can be about a replicated table. Never those with passwords."""
    assert binlog.concerns(sql.encode(), "shop", {"orders", "items", "it`s"}) is expected


NOW = 1_800_000_000


@pytest.mark.parametrize("change, expected", [
    ({}, []),
    ({"state": CONNECTING, "since": NOW - 60, "message": "timed out"}, []),
    ({"state": CONNECTING, "since": NOW - 600, "message": "timed out"}, ["can't be reached since", "keeps trying", "can be deleted earlier"]),
    ({"bytes": 55}, ["More than 50%"]), ({"bytes": 85, "grown": 30}, ["More than 80%", "30 B were added in the last hour"]),
    ({"state": FULL, "message": "The disk is full", "bytes": 100}, ["The disk is full", "goes on by itself"]),
    ({"current_at": NOW - 4 * 86400}, ["may be lost soon", "4 days"]), ({"current_at": NOW - 6 * 86400}, ["very soon"]),
    ({"state": STOPPED, "message": "MySQL deleted its log", "lost": True}, ["MySQL deleted its log"]),
    ({"hidden_at": NOW - 5}, ["last at", "sql_log_bin", "copy the tables again"]),
    ({"hidden_at": NOW - 5, "hidden_sessions": 2}, ["2 open sessions have logging turned off now", "seen since", "verify"]),
    ({"hidden_blind": "they are full"}, ["may go unnoticed", "they are full"]), ({"settings": "binlog_format is MIXED"}, ["binlog_format is MIXED"])])
def test_warnings(change, expected):
    """What is wrong, and nothing when all is well. No forecast of when it will be full."""
    s = collector.Status(COLLECTING, NOW - 9999, NOW, 1, 100, current_at=NOW - 1, retention_s=7 * 86400)
    found = " ".join(collector.warnings(replace(s, **change), NOW).values())
    assert all(text in found for text in expected) and bool(found) == bool(expected) and "full in" not in found


# ---------------------------------------------------------------- with a server

def until(condition, seconds=20):
    """Wait for something to become true."""
    deadline = time.monotonic() + seconds
    while not (found := condition()):
        assert time.monotonic() < deadline, "it didn't happen in time"
        time.sleep(0.02)
    return found


@pytest.fixture
def ready(tmp_path):
    """The test database with the first copy made. `plan` is the replication, `end()` the end of MySQL's log."""
    with database("REPEATABLE-READ", tmp_path) as db:
        yield from _ready(db)


def _ready(db):
    """What `ready` adds to it."""
    CDC(db.settings).init(TABLES)
    db.plan = state.load(db.settings.warehouse)
    db.end = lambda: binlog.position(*replication.log_end(db.connection))
    db.folder = collector.folder(db.settings.warehouse)
    spool.delete(db.folder)                          # what was saved during the copy: here every test begins with nothing
    db.running = []

    def collect(settings=db.settings, **options):
        c = Collector(settings, db.plan, **options)
        c.start()
        db.running.append(c)
        return c
    db.collect = collect
    yield db
    for c in db.running:
        c.stop()


def caught_up(db):
    """Wait until everything that is in MySQL's log now is saved."""
    end = db.end()
    until(lambda: (s := collector.status(db.settings.warehouse)) and s.state == COLLECTING and s.position >= end)


def replayed(db):
    """The first copy with all saved changes applied: {table: rows}. An old row that isn't there is an error."""
    copies = {t: Counter(copied(db.settings, t)) for t in TABLES}
    decoder = description = None
    changes, last = [], db.plan.position
    for head, item in read(db.folder, db.plan.position):
        if head.description != description:
            description, decoder = head.description, row_values.Decoder(bytes.fromhex(head.description))
        if isinstance(item, spool.End):
            assert item.previous >= last or item.previous == head.start
            for table, old, new in changes:
                if old:
                    assert copies[table][tuple(map(int, old))] > 0, (table, old)
                    copies[table][tuple(map(int, old))] -= 1
                if new:
                    copies[table][tuple(map(int, new))] += 1
            changes, last = [], item.end
        elif item[4] in binlog.ROWS | {binlog.TABLE_MAP} and hasattr(event := decoder.event(item), "columns_present_bitmap"):
            changes += [(event.table, old, new) for old, new in row_values.read_rows(event)]
    return {t: sorted(rows.elements()) for t, rows in copies.items()}


def same(db):
    """The copy plus what was saved is what MySQL has."""
    caught_up(db)
    found = replayed(db)
    for table in TABLES:
        assert found[table] == rows_of(db, table), table


@needs_mysql
def test_everything_is_saved_while_others_write(ready, monkeypatch):
    """Over several binlog files and several of our own."""
    monkeypatch.setattr(spool, "FILE_BYTES", 20_000)
    ready.collect()
    with Writers():
        for _ in range(3):
            time.sleep(0.4)
            ready.execute("FLUSH BINARY LOGS")
    same(ready)
    assert len(spool.files(ready.folder)) > 4 and ready.running[0].status.state == COLLECTING


@needs_mysql
def test_killed_again_and_again(ready):
    """The process is killed at random moments, without a chance to clean up."""
    code = ("import json, sys, time; from pg2lake.cdc import state; from pg2lake.connection.config import make_settings;"
            "from pg2lake.sources.mysql.collector import Collector;"
            "url, home = sys.argv[1:]; s = make_settings(url, schema='%s', kind='mysql', home=home);"
            "c = Collector(s, state.load(s.warehouse)); print('ready', flush=True); c.run()" % DB)
    r, places = random.Random(5), []
    with Writers():
        for _ in range(rounds(6, 4)):
            process = subprocess.Popen([sys.executable, "-c", code, URL, str(ready.home)], stdout=subprocess.PIPE)
            process.stdout.readline()
            time.sleep(r.uniform(0.05, 1.3))
            process.send_signal(signal.SIGKILL), process.wait(), process.stdout.close()
            places.append(sum(p.stat().st_size for p in spool.files(ready.folder)))
    assert places[-1] > places[0]
    ready.collect()
    same(ready)


class Proxy:
    """Stands between pg2lake and MySQL, and can stop passing anything on without closing a connection."""

    def __init__(self):
        """Listen on a free port."""
        self.silent, self.connections, self.pairs = False, 0, []
        self.server = socket.create_server(("127.0.0.1", 0))
        self.port = self.server.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        """A connection of our own to MySQL for each."""
        while True:
            try:
                client, _ = self.server.accept()
            except OSError:
                return
            self.connections += 1
            target = socket.create_connection((login()["host"], login()["port"]))
            pair = (client, target)
            self.pairs.append(pair)
            for a, b in (pair, pair[::-1]):
                threading.Thread(target=self._pass, args=(a, b, self.connections), daemon=True).start()

    def _pass(self, source, target, number):
        """From one to the other, until told to be silent. Later connections work."""
        try:
            while data := source.recv(65536):
                if self.silent and number <= self.silent:
                    continue
                target.sendall(data)
        except OSError:
            pass
        for s in (source, target):
            s.close()

    def close(self):
        """Stop listening."""
        self.server.close()


@needs_mysql
def test_a_connection_that_goes_silent(ready, monkeypatch):
    """Nobody closes it, but nothing arrives any more: it is made again, and nothing is missing."""
    monkeypatch.setattr(collector, "SILENCE_S", 2.5)
    proxy = Proxy()
    here = f"port={login()['port']}"
    c = ready.collect(replace(ready.settings, dsn=ready.settings.dsn.replace(here, f"port={proxy.port}")
                              .replace(login()["host"], "127.0.0.1")))
    with Writers():
        until(lambda: getattr(c, "status", None) and c.status.state == COLLECTING)
        proxy.silent = before = proxy.connections
        until(lambda: c.status.state == CONNECTING)
        until(lambda: c.status.state == COLLECTING and proxy.connections > before)
    same(ready)
    proxy.close()


@needs_mysql
def test_lost_connections(ready):
    """MySQL ends the connection again and again."""
    c = ready.collect()
    with Writers():
        for _ in range(3):
            until(lambda: getattr(c, "status", None) and c.status.state == COLLECTING)
            ready.execute("SELECT id FROM information_schema.processlist WHERE command LIKE 'Binlog Dump%'")
            for number, in ready.fetchall():
                try:
                    ready.execute(f"KILL {number}")
                except pymysql.err.OperationalError as error:          # an earlier one that ended just now
                    if error.args[0] != pymysql.constants.ER.NO_SUCH_THREAD:
                        raise
            until(lambda: c.status.state == CONNECTING)
    same(ready)
    assert c.error is None


@needs_mysql
def test_files_too_large_to_ask_for(ready, monkeypatch):
    """A single transaction can make a binlog file larger than 4 GB, and MySQL can't be asked for a place beyond that. Then it is
    read again from the last place before. Here that border is at 100 KB."""
    monkeypatch.setattr(binlog, "REACHABLE", 100_000), monkeypatch.setattr(spool, "FILE_BYTES", 20_000)
    ready.execute("FLUSH BINARY LOGS")
    ready.plan.position = ready.end()                # nothing was written since the copy
    asked, real = [], binlog.stream
    monkeypatch.setattr(binlog, "stream", lambda conn, file, offset, *a: (asked.append(offset), real(conn, file, offset, *a))[1])
    with Writers():
        until(lambda: binlog.split(ready.end())[1] > 200_000)
        for _ in range(3):
            c = ready.collect()
            time.sleep(0.4)
            c.stop()
        ready.execute("FLUSH BINARY LOGS")
        ready.collect()
        time.sleep(0.3)
    same(ready)
    assert max(asked) < 100_000 and len(asked) == 4


@needs_mysql
def test_the_log_was_deleted(ready):
    """While pg2lake was off. It says so, and doesn't go on."""
    ready.collect().stop()
    ready.execute("INSERT INTO orders VALUES (1000001, 1)")
    ready.execute("FLUSH BINARY LOGS")
    ready.execute(f"PURGE BINARY LOGS TO '{replication.log_end(ready.connection)[0]}'")
    before = collector.status(ready.settings.warehouse).position
    c = ready.collect()
    c._thread.join(20)
    assert isinstance(c.error, LogLost) and "deleted its log file" in str(c.error)
    found = collector.status(ready.settings.warehouse)
    assert (found.state, found.lost, found.position) == (STOPPED, True, before)


def reset(db):
    """Delete MySQL's whole log, so that its files are numbered from 1 again."""
    db.execute("SELECT VERSION()")
    db.execute("RESET MASTER" if db.fetchone()[0].startswith("8.0") else "RESET BINARY LOGS AND GTIDS")


@needs_mysql
@pytest.mark.parametrize("longer", [False, True])
def test_the_numbering_starts_again(ready, longer):
    """After RESET BINARY LOGS there is soon a file with the same number again, but it is another one."""
    reset(ready)
    ready.plan.position = ready.end()
    ready.execute("INSERT INTO orders VALUES (1000001, 1)")
    ready.collect(), caught_up(ready), ready.running[0].stop()
    number, offset = binlog.split(collector.status(ready.settings.warehouse).position)
    time.sleep(1.1)                                  # the time of a file is in whole seconds
    reset(ready)
    while longer and binlog.split(ready.end())[1] <= offset + 500:
        ready.execute(f"INSERT INTO orders VALUES ({random.randrange(10**7, 10**9)}, 1)")
    c = ready.collect()
    c._thread.join(20)
    assert number == 1 and isinstance(c.error, LogLost)
    assert ("numbering started again" if longer else "shorter than") in str(c.error)


@needs_mysql
def test_another_server(ready):
    """Its positions mean something else."""
    ready.plan.server = "00000000-0000-0000-0000-000000000000"
    c = ready.collect()
    c._thread.join(20)
    assert isinstance(c.error, LogLost) and "Another MySQL server" in str(c.error)


@needs_mysql
def test_a_wrong_password_is_not_tried_again(ready, monkeypatch):
    """It could lock the account."""
    tries, connect = [], replication.connect
    monkeypatch.setattr(replication, "connect", lambda *a: (tries.append(1), connect(*a))[1])
    c = ready.collect(replace(ready.settings, dsn=ready.settings.dsn.replace(f"password={login()['password']}", "password=wrong")))
    c._thread.join(20)
    assert isinstance(c.error, NeedsHelp) and "Access denied" in str(c.error) and len(tries) == 1


@needs_mysql
def test_an_event_that_is_missing(ready, monkeypatch):
    """If anything doesn't arrive, it isn't noticed by MySQL, only by counting."""
    real = binlog.stream

    def stream(*args):
        """Loses one row change."""
        lost = False
        for event in real(*args):
            if event.kind in binlog.ROWS and not lost:
                lost = True
                continue
            yield event
    monkeypatch.setattr(binlog, "stream", stream)
    ready.execute("INSERT INTO orders VALUES (1000001, 1)")
    c = ready.collect()
    c._thread.join(20)
    assert isinstance(c.error, LogLost) and "is missing after" in str(c.error)


@needs_mysql
def test_the_limit(ready, monkeypatch):
    """It stops at the limit without losing anything, and goes on by itself when there is room."""
    monkeypatch.setattr(collector, "FULL_POLL_S", 0.1), monkeypatch.setattr(spool, "FILE_BYTES", 20_000)
    c = ready.collect(limit=100_000)
    with Writers():
        until(lambda: getattr(c, "status", None) and c.status.state == FULL)
        time.sleep(0.5)
        size = spool.size(ready.folder)
        time.sleep(0.5)
        assert spool.size(ready.folder) == size and "limit" in c.status.message
        c.limit = 10**9
        until(lambda: c.status.state == COLLECTING)
    same(ready)


@needs_mysql
def test_a_transaction_larger_than_the_limit(ready, monkeypatch):
    """Nothing of it stays, and it says what is needed."""
    monkeypatch.setattr(collector, "FULL_POLL_S", 0.1), monkeypatch.setattr(collector, "ROOM_BYTES", 10_000)
    c = ready.collect(limit=200_000)
    caught_up(ready)
    ready.execute("SET SESSION cte_max_recursion_depth = 100000")
    ready.execute("INSERT INTO orders WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100000) "
                  "SELECT 10000000 + i, 1 FROM n")
    until(lambda: c.status.state == FULL)
    assert spool.size(ready.folder) < 20_000 and "single transaction needs more than" in c.status.message
    c.limit = 10**9
    same(ready)


@needs_mysql
def test_a_full_disk(ready, monkeypatch):
    """Writing itself fails, in the middle of anything."""
    monkeypatch.setattr(collector, "FULL_POLL_S", 0.1)
    real, left = spool._to_disk, [3]

    def to_disk(file):
        """No room, a few times."""
        if left[0]:
            left[0] -= 1
            raise OSError(28, "No space left on device")
        real(file)
    monkeypatch.setattr(spool, "_to_disk", to_disk)
    c = ready.collect()
    with Writers():
        until(lambda: not left[0] and c.status.state == COLLECTING)
    same(ready)


@needs_mysql
def test_what_is_kept(ready):
    """Statements about our tables and the ends of prepared transactions, but nothing of other tables."""
    ready.collect()
    for sql in ("CREATE TABLE secret (id INT PRIMARY KEY, v TEXT)", "INSERT INTO secret VALUES (1, 'not for the spool')",
                "ALTER TABLE orders ADD INDEX by_v (v)", "XA START 'x'", "INSERT INTO orders VALUES (1000001, 1)", "XA END 'x'",
                "XA PREPARE 'x'", "XA COMMIT 'x'", "TRUNCATE TABLE items", "CREATE USER orders@h IDENTIFIED BY 'not this either'",
                "DROP USER orders@h"):
        ready.execute(sql)
    caught_up(ready)
    data = b"".join(p.read_bytes() for p in spool.files(ready.folder))
    assert b"not for the spool" not in data and b"secret" not in data and b"orders@h" not in data and b"`orders`@`h`" not in data
    kinds = [item[4] for _, item in read(ready.folder, ready.plan.position) if isinstance(item, bytes)]
    text = [bytes(item) for _, item in read(ready.folder, ready.plan.position) if isinstance(item, bytes) and item[4] == binlog.QUERY]
    assert binlog.XA_PREPARE in kinds and sum(b"XA COMMIT" in t for t in text) == 1
    assert sum(b"ADD INDEX by_v" in t for t in text) == 1 and sum(b"TRUNCATE TABLE items" in t for t in text) == 1


@needs_mysql
def test_only_one_at_a_time(ready):
    """Two would write to the same files."""
    first = ready.collect()
    caught_up(ready)
    second = Collector(ready.settings, ready.plan)
    second.run(0)
    assert isinstance(second.error, state.Busy)
    assert first.status.state == COLLECTING


@needs_mysql
def test_logging_turned_off_for_a_session(ready):
    """It is noticed at setup and while running, and cleared by nothing but the user's own check."""
    def hidden():
        return next(c for c in replication.check(ready.connection, DB, TABLES) if c.name == "changes hidden from the log")
    ready.execute("TRUNCATE performance_schema.events_statements_summary_by_digest")
    assert hidden().ok and not hidden().warning
    session = connection()
    with session.cursor() as cursor:
        cursor.execute("SET sql_log_bin = 0")
        assert "1 open session has logging turned off" in hidden().warning
        cursor.execute("INSERT INTO orders VALUES (1000001, 1)")
    session.close()
    assert "Someone has turned logging off" in hidden().warning
    c = ready.collect()
    caught_up(ready)
    assert any("sql_log_bin" in w for w in collector.warnings(c.status, time.time()).values())
    assert json.loads((ready.folder / "status.json").read_text())["hidden_at"]
    ready.execute("TRUNCATE performance_schema.events_statements_summary_by_digest")        # for the other tests
