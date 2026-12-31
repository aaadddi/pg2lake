"""Saves MySQL's binlog on this computer as soon as it is written, because MySQL deletes it by age, read or not.

    MySQL's binlog -> Collector (always connected) -> the spool (spool.py) -> applied to the copies later

Only the changes of the replicated tables are kept, in whole transactions and as MySQL sent them. It never goes on over a gap:
the server, the binlog file and the place in it must be the ones where the last connection ended, and every event must begin
where the one before ended. A lost connection is made again by itself. What only a person can solve ends it, with the reason
in its status.
"""

import errno
import json
import os
import random
import shutil
import threading
import time
import uuid
from collections import deque
from dataclasses import asdict, dataclass, fields, replace
from pathlib import Path

import pymysql

from ...formatting import human, local_time
from . import binlog, cascades, hidden, replication, row_values, spool, statements

FOLDER = "cdc-spool"
STATUS_FILE, LOCK_FILE, STOP_FILE = "status.json", "lock", "stop"
START_S = 5
STOP_S = 45                                  # how long end_all() waits for it: longer than SILENCE_S
KEEP_FREE = 5 << 30                          # bytes that are always left on the disk
HEARTBEAT_S = 1                              # MySQL says that there is nothing new. Then what was read is saved, too
SILENCE_S = 30                               # without even that, the connection is dead
SAVE_S = 1                                   # how often what was read is made safe
ROOM_BYTES = 8 << 20                         # within a transaction, look at the disk again after this much
LONGEST_WAIT_S = 60                          # between two tries to connect
TROUBLE_S = 300                              # a lost connection is worth a warning after this long
BLIND_S = 60                                 # not being able to look for sessions without logging is, after this long
LOOK_S = 300                                 # how often the settings of the log are read again
FULL_POLL_S = 5
REFUSALS = 3                                 # MySQL may refuse the log for a passing reason, but not again and again

_REFUSED = 1236

CONNECTING, COLLECTING, FULL, STOPPED = "connecting", "collecting", "full", "stopped"


class LogLost(Exception):
    """Part of the log is gone, or belongs to something else: the tables have to be copied again."""


class NeedsHelp(ValueError):
    """Collecting can't go on until someone changes something. Nothing is lost yet."""


class _Full(Exception):
    """The limit is reached, or the disk is nearly full. The bytes of the transaction that didn't fit are in args."""


@dataclass
class Status:
    """What the collector is doing, for whoever shows it. Also in the spool folder, for other processes.

    state           one of the four above; `since` when
    message         why it isn't collecting
    lost            it stopped because changes are missing: the tables have to be copied again
    position        everything before this is saved on this computer
    current_at      when it last had everything that MySQL had logged
    bytes, limit    what the saved log takes, and may take
    grown           bytes saved in the last hour
    retention_s     MySQL's setting for how long it keeps its log; None if it keeps it, or that isn't known
    hidden_at       when a session last turned logging off or on, after the first copy (hidden.py). By this computer's clock
    hidden_seen     the last time that was taken from MySQL's statistics, by MySQL's clock
    hidden_sessions how many have it turned off now
    hidden_blind    why such sessions may go unnoticed, and what to do about it
    hidden_failing  since when looking for them fails, with the last reason in hidden_error; None if it works
    settings        what is wrong with MySQL's settings of the log
    rules           which foreign keys it follows (cascades.version)
    """
    state: str
    since: float
    updated: float
    position: int
    limit: int
    message: str = ""
    lost: bool = False
    current_at: float = 0
    bytes: int = 0
    grown: int = 0
    retention_s: float | None = None
    hidden_at: float | None = None
    hidden_seen: float | None = None
    hidden_sessions: int = 0
    hidden_blind: str = ""
    hidden_failing: float | None = None
    hidden_error: str = ""
    settings: str = ""
    rules: str = ""


def folder(warehouse: Path) -> Path:
    """Where a replication saves the log."""
    return warehouse / FOLDER


def status(warehouse: Path) -> Status | None:
    """What a collector, in any process, said last. None if there never was one. It can be a newer version of pg2lake than this one:
    what only that one knows is left out."""
    try:
        saved = json.loads((folder(warehouse) / STATUS_FILE).read_text())
        return Status(**{f.name: saved[f.name] for f in fields(Status) if f.name in saved})
    except (FileNotFoundError, ValueError):
        return None


def warnings(s: Status, now: float) -> dict[str, str]:
    """What the user should know, each with what to do, by the kind of trouble. Only what was measured: nobody knows how fast the log will grow, and
    MySQL's setting is no promise, because its log can also be deleted by hand."""
    out, behind = {}, now - s.current_at
    waiting = f"Changes are saved up to {local_time(s.current_at)}. " if s.current_at else ""
    kept = (f"MySQL is set to keep its log for {replication._duration(s.retention_s)}, but it can be deleted earlier"
            if s.retention_s else "What isn't saved here is only in MySQL's own log")
    used = f"The saved log takes {human(s.bytes)} of the {human(s.limit)} it may; {human(s.grown)} were added in the last hour"
    if s.state == STOPPED and s.message:
        out["stopped"] = f"{s.message}. " + ("" if s.lost else f"{waiting}{kept}.")
    elif s.state == FULL:
        out["full"] = (f"{s.message}. {waiting}{kept}. {used}. Collecting goes on by itself when saved changes were applied, or "
                       "when there is more room.")
    elif s.state == CONNECTING and now - s.since > TROUBLE_S:
        out["connection"] = f"MySQL can't be reached since {local_time(s.since)}: {s.message}. pg2lake keeps trying. {waiting}{kept}."
    if s.state != FULL and (level := next((n for n in (80, 50) if s.bytes >= s.limit * n / 100), None)):
        out[f"{level}%"] = (f"More than {level}% of the space for the saved log is used. {used}. Find out why changes aren't being "
                            "applied, or raise the limit.")
    if s.retention_s and s.current_at and not s.lost and behind > s.retention_s / 2:
        soon = "very soon" if behind > s.retention_s * 0.75 else "soon"
        out[soon] = f"Changes may be lost {soon}: nothing was saved for {replication._duration(behind)}. {kept}."
    if s.hidden_at:
        out[f"hidden {s.hidden_at:.0f}"] = (
            (f"{hidden.count_text(s.hidden_sessions)} in MySQL, seen since {local_time(s.hidden_at)}" if s.hidden_sessions else
             f"Someone turned logging off or on for a session in MySQL, last at {local_time(s.hidden_at)}")
            + f" (sql_log_bin). {hidden.SAY}. `pg2lake verify` shows whether the copies miss any. Then copy the tables again.")
    if s.hidden_blind:
        out["hidden blind"] = f"Sessions that turn logging off (sql_log_bin = 0) may go unnoticed. {hidden.SAY}. The reason: {s.hidden_blind}"
    if s.hidden_failing and s.state in (COLLECTING, FULL) and now - s.hidden_failing > BLIND_S:
        out["hidden failing"] = (f"Since {local_time(s.hidden_failing)}, pg2lake can't look as it should for sessions that turn logging off "
                                 f"(sql_log_bin = 0), so they may go unnoticed. {hidden.SAY}. It keeps trying. The reason: {s.hidden_error}")
    if s.settings:
        out["settings"] = f"MySQL's settings changed: {s.settings}"
    return out


def active(warehouse: Path) -> bool:
    """Is any process collecting for this replication?"""
    from ...cdc import state

    return state.is_held(folder(warehouse) / LOCK_FILE)


def check_log(conn, plan, resume: int) -> None:
    """Is this the same server, and does it still have the log from `resume`? LogLost if not."""
    server = replication._rows(conn, "SELECT @@server_uuid")[0][0]
    if server != plan.server:
        raise LogLost("Another MySQL server answers now, such as after a failover or a restored backup. Positions in its log "
                      "mean something else, so the tables have to be copied again")
    number, offset = binlog.split(resume)
    name = file_name(plan, number)
    there = {row[0]: int(row[1]) for row in replication._rows(conn, "SHOW BINARY LOGS")}
    if name not in there:
        raise LogLost(f"MySQL deleted its log file {name} before all of it was saved. Changes are missing, so "
                      "the tables have to be copied again")
    if there[name] < offset:
        raise LogLost("MySQL's log is shorter than what was already read from it, such as after a crash or RESET BINARY LOGS. "
                      "The tables have to be copied again")


def file_name(plan, number: int) -> str:
    """A binlog file's full name."""
    return f"{plan.log_name}.{number:06d}"


def check_restart(settings, plan, conn) -> None:
    """Could a collector go on from where the last one ended? LogLost if not. state.Busy if one is running."""
    from ...cdc import state

    folder(settings.warehouse).mkdir(parents=True, exist_ok=True)
    with state.exclusive(folder(settings.warehouse) / LOCK_FILE, "The log is being saved already", 2):
        saved = spool.Spool(folder(settings.warehouse), plan.position)
        saved.close()
        check_log(conn, plan, saved.resume)


def end_all(warehouse: Path) -> None:
    """Make the collector end, in whichever process it is, and delete everything that was saved."""
    from ...cdc import state

    if not folder(warehouse).exists():
        return
    (folder(warehouse) / STOP_FILE).touch()
    try:
        with state.exclusive(folder(warehouse) / LOCK_FILE, "Another process is still saving MySQL's log for this replication. Stop "
                             "its `pg2lake cdc run`, then try again", STOP_S):
            pass
    except state.Busy:
        (folder(warehouse) / STOP_FILE).unlink(missing_ok=True)
        raise
    spool.delete(folder(warehouse))


class Collector:
    """Keeps the spool of one replication up to date, in a thread of its own or with run()."""

    def __init__(self, settings, plan, limit: int | None = None, watched: list[str] | None = None):
        """`plan` is the state.Pipeline: which server, which log, and the position its copies hold. Without a `limit`, the plan's
        is followed, also when it is changed later. `watched` are the tables whose changes are kept, by default the replicated ones."""
        self.settings, self.plan, self.limit, self._own_limit = settings, plan, limit or plan.log_limit, limit is not None
        self.tables = set(plan.tables if watched is None else watched)
        self.folder = folder(settings.warehouse)
        self.watch_s, self._hidden = plan.watch_sessions_s, None
        self._watch(plan.cascades)
        self.error: Exception | None = None
        self._stop, self._begun, self._thread = threading.Event(), threading.Event(), None

    def _watch(self, rules: list[dict]) -> None:
        """Which tables that aren't replicated have to be looked at, too."""
        self.finder = cascades.Finder(rules)
        self.watching = cascades.outside(rules, self.settings.schema, self.tables)

    # ---- starting and stopping

    def start(self, wait_s: float = 2) -> None:
        """Begin in a thread of its own. If another process is collecting, wait up to `wait_s` for it to end: then `error` is
        state.Busy. Returns when it has begun, so that its status is no longer an old one. If it hasn't a few seconds after that, it
        never will, and `error` says so."""
        from ...cdc import state

        self._thread = threading.Thread(target=self.run, args=(wait_s,), name="pg2lake-mysql-log", daemon=True)
        self._thread.start()
        if not self._begun.wait(wait_s + START_S):
            self._stop.set()                         # the caller may no longer hold off a new plan, so it must not begin later
            self.error = state.Busy("Saving MySQL's log didn't begin in time. Try again")

    @property
    def alive(self) -> bool:
        """Is it still at work?"""
        return self._thread is not None and self._thread.is_alive()

    def stop(self) -> None:
        """End it, with everything saved that has arrived in whole transactions."""
        self._stop.set()
        if self._thread:
            self._thread.join()

    def run(self, wait_s: float = 2) -> None:
        """Collect until stop(), or until only a person can help: then `error` and the status say why."""
        from ...cdc import state

        try:
            self._run(wait_s)
        except state.Busy as error:
            self.error = error
        finally:
            self._begun.set()

    def _run(self, wait_s: float) -> None:
        """run, with the lock."""
        from ...cdc import state

        self.folder.mkdir(parents=True, exist_ok=True)
        with state.exclusive(self.folder / LOCK_FILE, "Another process is saving this replication's log already", wait_s):
            if self._stop.is_set():                  # too late: see start()
                return
            before = status(self.settings.warehouse)
            now = time.time()
            self.status = Status(CONNECTING, now, now, self.plan.position, self.limit,
                                 current_at=before.current_at if before else self.plan.created_at,
                                 # Not in the future, after the clock was put back: nothing new would be told until then
                                 hidden_at=min(before.hidden_at, now) if before and before.hidden_at else None,
                                 hidden_seen=before.hidden_seen if before else None, bytes=spool.size(self.folder))
            self._grown, self._told, self._published, self._looked = deque(), 0.0, 0.0, 0.0
            self._spool, self._tries, self._refused = None, 0, 0
            self._say(CONNECTING, "")
            self._begun.set()
            self._hidden = hidden.Watch(self.settings, self.status, self.plan.created_at, self.watch_s)
            try:
                try:
                    self._hidden.start()
                    self._collect()
                finally:
                    self._hidden.close()
                self._say(STOPPED, "")
            except Exception as error:
                self.error = error
                self._tidy()
                self._say(STOPPED, str(error) or type(error).__name__, lost=isinstance(error, LogLost))
            finally:
                if self._spool:
                    try:
                        self._spool.close()
                    except spool.WriteFailed:
                        pass

    def _collect(self) -> None:
        """Connect again and again, until stop()."""
        while not self._stop.is_set():
            try:
                if self._spool is None:
                    self._spool = spool.Spool(self.folder, self.plan.position)
                self._session()
            except _Full as full:
                self._tidy()
                self._wait_for_room(*full.args)
            except spool.WriteFailed as failed:
                self._spool = None                   # what is on disk decides where to go on
                if failed.__cause__.errno not in (errno.ENOSPC, errno.EDQUOT):       # rights, or a broken disk
                    raise NeedsHelp(f"The log can't be saved in {self.folder}: {failed}") from failed
                self._wait_for_room(0, "The disk is full")
            except binlog.Damaged as error:
                self._wait_to_retry(f"{error}")
            except (pymysql.err.MySQLError, OSError) as error:
                self._check_error(error)
                self._wait_to_retry(str(error.args[-1]) if error.args else type(error).__name__)

    def _check_error(self, error: Exception) -> None:
        """End it if trying again is no use."""
        code, text = error.args[0] if error.args else None, str(error.args[-1]) if error.args else ""
        if code in replication.ONLY_A_PERSON:
            raise NeedsHelp(f"MySQL doesn't let pg2lake in: {text}") from error
        if code == _REFUSED and "same server" not in text:             # that one means our own old connection
            self._refused += 1
            if self._refused >= REFUSALS:
                raise NeedsHelp(f"MySQL refuses to send its log: {text}") from error

    def _wait_to_retry(self, why: str) -> None:
        """Wait longer each time, up to a minute."""
        self._tidy()
        self._say(CONNECTING, why, since=self.status.since if self.status.state == CONNECTING else None)
        ends = time.monotonic() + min(LONGEST_WAIT_S, 2 ** self._tries) * random.uniform(0.8, 1)
        while (left := ends - time.monotonic()) > 0 and not self._stop.wait(min(1, left)):
            self._follow()
        self._tries = min(self._tries + 1, 10)

    def _tidy(self) -> None:
        """Save what is complete and drop the rest. If that fails, what is on disk decides where to go on."""
        try:
            if self._spool:
                self._spool.discard()
                self._spool.flush()
        except spool.WriteFailed:
            self._spool = None

    # ---- room on the disk

    def _room(self) -> int:
        """Bytes that may still be written."""
        return min(self.limit - spool.size(self.folder), shutil.disk_usage(self.folder).free - KEEP_FREE)

    def _why_full(self) -> str:
        """Which of the two it is."""
        if self.limit - spool.size(self.folder) <= 0:
            return f"The saved log has reached its limit of {human(self.limit)}"
        return f"Less than {human(KEEP_FREE)} are free on the disk"

    def _wait_for_room(self, needed: int, why: str) -> None:
        """Wait until there is clearly more room. `needed` is what one transaction already took when it didn't fit."""
        if needed > 0 and spool.size(self.folder) < self.limit / 10:
            why += f". A single transaction needs more than {human(needed)}, so the limit or the free space must be raised"
        self._new_file_when_full()
        self._say(FULL, why)
        while not self._stop.is_set() and self._room() < max(min(self.limit, KEEP_FREE) / 10, 1.5 * needed):
            self._stop.wait(FULL_POLL_S)
            self._look_again()                       # that can take long, and nothing else looks if the login may have few connections
            self._say(FULL, why, since=self.status.since)

    def _new_file_when_full(self) -> None:
        """Everything that is saved can then be deleted once it is applied. The newest file never is, and it could take nearly
        all the room."""
        s = self._spool
        if s and s.head and s.position > s.head.start and binlog.split(s.position)[1] < binlog.REACHABLE:
            try:
                s.new_file(replace(s.head, previous=s.position, start=s.position))
            except spool.WriteFailed:
                self._spool = None

    # ---- one connection

    def _session(self) -> None:
        """Check that the log goes on where we ended, then save what comes, until the connection breaks or stop()."""
        if self._room() <= 0:
            raise _Full(0, self._why_full())
        with replication.connect(self.settings, SILENCE_S) as conn:
            check_log(conn, self.plan, self._spool.resume)
            self._look(conn)
            self._hidden.look_along(conn)            # here as well, so that a short run has looked once
            file, offset = binlog.split(self._spool.resume)
            reader = _Reader(self, self._spool, file, offset)
            who = self._identity()
            try:
                for event in binlog.stream(conn, self._name(file), offset, who.int % (2**32 - 2) + 1, str(who), HEARTBEAT_S):
                    self._tries = self._refused = 0
                    if self.status.state != COLLECTING:
                        self._say(COLLECTING, "")
                    reader.take(event)
                    self._tell()
                    if self._stop.is_set():
                        break
            finally:
                conn._force_close()                  # there is no polite way to end the stream
        self._tidy()

    def _name(self, number: int) -> str:
        """A binlog file's full name."""
        return file_name(self.plan, number)

    def _identity(self) -> uuid.UUID:
        """What this replication calls itself. MySQL ends a connection when another comes with the same name: right for our own
        old one, wrong for anybody else's. So it is random, and kept."""
        path = self.folder / "replica-id"
        if not path.exists():
            path.write_text(str(uuid.uuid4()))
        return uuid.UUID(path.read_text().strip())

    def _look(self, conn) -> None:
        """Read again what an administrator can change at any time."""
        self._looked = time.monotonic()
        show = dict(replication._rows(conn, "SHOW GLOBAL VARIABLES"))
        on_rds = replication._on_rds(show)
        try:
            self.status.retention_s = (replication._rds_retention_s(conn, "aurora_version" in show) if on_rds else
                                       replication._retention_s(show))
        except pymysql.err.MySQLError:
            self.status.retention_s = None
        wrong = [c for name in replication._LOG_SETTINGS if name in show
                 if not (c := replication._check_setting(show, name, on_rds)).ok]
        self.status.settings = "; ".join(f"{c.name} is {c.detail}" for c in wrong)

    # ---- called by the reader

    def tick(self, committed_at: int | None = None) -> None:
        """Between transactions: make what was read safe about once a second, and tell how it is going. `committed_at` is the time
        of the last transaction; without it, MySQL has nothing more."""
        now = time.monotonic()
        if committed_at is not None and now - self._told < SAVE_S:
            return
        self._spool.flush(int(committed_at or time.time()))
        self.status.current_at = committed_at or time.time()
        self._say(COLLECTING, "", since=self.status.since)
        if self._room() <= 0:
            raise _Full(0, self._why_full())
        self._look_again()

    def _look_again(self) -> None:
        """If it is time, _look and look for hidden changes, on a connection only for that."""
        if time.monotonic() - self._looked <= LOOK_S:
            return
        self._looked = time.monotonic()
        try:
            with replication.connect(self.settings, SILENCE_S) as conn:
                self._look(conn)
                self._hidden.look_along(conn)
        except (pymysql.err.MySQLError, OSError) as error:         # the next time, then
            self._hidden.missed(error)

    def _tell(self) -> None:
        """Within a transaction, which can take long: go on looking for hidden changes, and tell about once a second what is known. Nothing
        is made safe and no other tables are followed before it is complete: that is for tick()."""
        if time.monotonic() - self._published >= SAVE_S:
            from ...cdc import state

            if plan := state.load(self.settings.warehouse):
                self._look_every(plan.watch_sessions_s)
            self._look_again()
            s = self.status
            self._publish(s.state, s.message, s.since, s.lost)

    def check_room(self, written: int) -> None:
        """Within a large transaction. `written` are its bytes so far."""
        if self._room() <= 0:
            raise _Full(written, self._why_full())

    def _follow(self) -> None:
        """Take over what was changed outside: the limit, the foreign keys, or that the replication is being removed."""
        from ...cdc import state

        if (self.folder / STOP_FILE).exists():
            self._stop.set()
        if plan := state.load(self.settings.warehouse):
            self.limit = self.limit if self._own_limit else plan.log_limit
            self._look_every(plan.watch_sessions_s)
            if plan.cascades != self.finder.rules:
                self._watch(plan.cascades)

    def _look_every(self, seconds: float) -> None:
        """How often to look for sessions without logging, from now on."""
        self.watch_s = seconds
        if self._hidden:
            self._hidden.every_s = seconds

    def _say(self, state: str, message: str, since: float | None = None, lost: bool = False) -> None:
        """Take over what was changed outside, and save the status."""
        self._follow()
        self._told = time.monotonic()
        self._publish(state, message, since, lost)

    def _publish(self, state: str, message: str, since: float | None, lost: bool) -> None:
        """Save the status, replacing the file at once so that nobody reads half of it."""
        self._published, now = time.monotonic(), time.time()
        s = self.status
        size = spool.size(self.folder)
        self._grown.append((now, max(0, size - s.bytes)))
        while self._grown[0][0] < now - 3600:
            self._grown.popleft()
        s.state, s.message, s.lost, s.since, s.updated = state, message, lost, since or now, now
        s.bytes, s.limit, s.grown = size, self.limit, sum(n for _, n in self._grown)
        s.position = self._spool.saved if self._spool else s.position
        s.rules = cascades.version(self.finder.rules)
        path, body = self.folder / STATUS_FILE, self._hidden.copy_of_status() if self._hidden else asdict(s)
        try:
            path.with_suffix(".new").write_text(json.dumps(body))
            os.replace(path.with_suffix(".new"), path)
        except OSError:                              # a full disk: it is said again soon
            pass


class _Reader:
    """Follows the events of one connection: checks that none is missing, and finds the transactions."""

    def __init__(self, collector: Collector, into: spool.Spool, file: int, offset: int):
        """Begins at `into.resume`, which can be before `into.position`."""
        self.collector, self.spool = collector, into
        self.schema, self.tables = collector.settings.schema, collector.tables
        self.file, self.offset = file, offset
        self.begun = False                           # MySQL has sent the first file's name
        self._decoder = self._described = None
        self._forget()

    def _forget(self) -> None:
        """Between transactions."""
        self.start, self.inside, self.waiting, self.kept = None, False, [], None
        self.written, self.looked, self.ids = 0, 0, set()
        self.rows = False                            # is something of a replicated table among it?
        self.parents, self.noted = {}, set()         # of the tables that are only watched: {id: name}, and what was noted

    def take(self, event: binlog.Event) -> None:
        """The next event."""
        kind = event.kind
        if kind in binlog.HEARTBEATS:
            if self.start is None:
                self.collector.tick()
            return
        if kind == binlog.ROTATE and not event.end:
            return self._file_begins(*binlog.next_file(event))
        begins_at = self.offset
        if event.end:                                # else it was made for this connection and isn't in the file
            self.offset += event.size
            if self.offset & 0xFFFFFFFF != event.end:
                raise LogLost(f"Part of MySQL's log is missing after {self._place(begins_at)}. The tables have to be copied again")
        if kind == binlog.FORMAT:
            return self._describe(event)
        if self._place(self.offset) <= self.spool.position and self.start is None:
            return                                   # read before: see End.resume
        if self.start is None:
            self._between(event, begins_at)
        else:
            self._in_transaction(event, begins_at)

    def _place(self, offset: int) -> int:
        """A place in this file as a position."""
        return binlog.position(f".{self.file}", offset)

    # ---- files

    def _file_begins(self, name: str, offset: int) -> None:
        """MySQL says which file comes now."""
        base, number = name.rsplit(".", 1)
        expected = self.file + 1 if self.begun else self.file
        if int(number) != expected or base != self.collector.plan.log_name:
            raise LogLost(f"MySQL's log goes on with the file {name}, not {self.collector._name(expected)}. The tables have to be "
                          "copied again")
        if self.start is not None:                   # MySQL crashed in the middle of it, and has undone it
            self.spool.discard()
            self._forget()
        self.begun, self.file, self.offset = True, expected, offset

    def _describe(self, event: binlog.Event) -> None:
        """The description at the start of a file, which is also sent when we begin in the middle of it."""
        head = self.spool.head
        if head and binlog.split(head.start)[0] == self.file:
            if head.created != event.time:
                raise LogLost(f"MySQL's log file {self.collector._name(self.file)} isn't the one that was read before: its numbering "
                              "started again, such as after RESET BINARY LOGS. The tables have to be copied again")
            return
        start = self._place(binlog.FIRST) if event.end else self.spool.position
        self._new_file(start, event.time, event.raw.hex())

    def _new_file(self, start: int, created: int, description: str) -> None:
        """Begin a file in the spool."""
        plan = self.collector.plan
        self.spool.new_file(spool.Head(plan.server, plan.log_name, self.spool.position, start, created, description))

    # ---- transactions

    def _between(self, event: binlog.Event, begins_at: int) -> None:
        """An event outside of a transaction. Anything unknown could be a change."""
        if event.kind in binlog.GTIDS:
            self.start, self.waiting = begins_at, [event.raw]
        elif event.kind == binlog.INCIDENT:
            raise LogLost("MySQL says itself that changes are missing in its log (an incident). The tables have to be copied again")
        elif event.kind in (binlog.ROTATE, binlog.STOP, binlog.PREVIOUS_GTIDS) or event.flags & binlog.IGNORABLE:
            if event.kind != binlog.ROTATE:
                self._done(begins_at, event)
        else:
            raise LogLost(f"MySQL's log has something at {self._place(begins_at)} that pg2lake doesn't know (kind {event.kind})")

    def _in_transaction(self, event: binlog.Event, begins_at: int) -> None:
        """Keep it if it is about our tables, and see whether it is the last one."""
        kind, last = event.kind, False
        if kind == binlog.TABLE_MAP:
            schema, table = binlog.table_name(event)
            if schema == self.schema and table in self.tables:
                self.ids.add(binlog.table_id(event))
                self._keep(event)
            else:
                self.ids.discard(binlog.table_id(event))
                self._see_parent(event, (schema, table))
        elif kind in binlog.ROWS:
            if binlog.table_id(event) in self.ids:
                self._keep(event)
            elif parent := self.parents.get(binlog.table_id(event)):
                self._note(event, parent)
        elif kind == binlog.QUERY:
            last = self._statement(event)
        elif kind in (binlog.XID, binlog.XA_PREPARE):
            last = True
        elif kind == binlog.COMPRESSED:
            raise NeedsHelp("A transaction in MySQL's log is compressed, which pg2lake can't read yet. An administrator can run "
                            "SET PERSIST binlog_transaction_compression = 'OFF'; and the tables have to be copied again")
        elif kind == binlog.INCIDENT:
            raise LogLost("MySQL says itself that changes are missing in its log (an incident). The tables have to be copied again")
        if last:
            self._done(begins_at, event)

    def _statement(self, event: binlog.Event) -> bool:
        """An SQL statement. Is it the end of the transaction?"""
        sql = binlog.statement(event)
        if not self.inside:
            if sql.startswith((b"BEGIN", b"XA START")):
                self.inside = True
                self.waiting.append(event.raw)
                return False
            # Such as ALTER TABLE, which is all by itself, or the end of an XA transaction that was prepared before.
            self.rows = True
            if sql.startswith(b"XA ") or binlog.concerns(sql, self.schema, self.tables):
                self._keep(event)
            return True
        if sql.startswith(b"ROLLBACK") and not sql.startswith(b"ROLLBACK TO"):
            self.spool.discard()                     # it also changed a table that can't be undone, so MySQL logged it anyway
            self.written = 0
            return True
        if sql.startswith(b"COMMIT"):
            return True
        if (self.rows and sql.startswith(b"ROLLBACK TO")) or self._changes_ours(event, sql):
            self._keep(event)
        else:
            self._note_statement(event, sql)
        return False

    def _changes_ours(self, event: binlog.Event, sql: bytes) -> bool:
        """Does a statement within a transaction change a replicated table? The names of our tables can also be part of other names or of
        values, so it is read the same way as when it is applied."""
        return binlog.concerns(sql, self.schema, self.tables) and statements.effect(
            sql.decode("utf-8", "replace"), binlog.database(event), self.schema, self.tables, binlog.sql_mode(event),
            self.collector.plan.any_case) is not None

    def _see_parent(self, event: binlog.Event, name: tuple[str, str]) -> None:
        """The description of a table that isn't replicated: only interesting if foreign keys lead from it to one that is."""
        self.parents.pop(binlog.table_id(event), None)
        if name in self.collector.watching:
            self.parents[binlog.table_id(event)] = name
            self._decode(event)

    def _note(self, event: binlog.Event, parent: tuple[str, str]) -> None:
        """Note once per transaction what a watched table's change can do to others. Its values are not saved."""
        finder = self.collector.finder
        if finder.needs_rows(parent, event.raw):
            found = self._decode(event)
            try:
                hit = finder.find(parent, event.raw, [c.name for c in found.columns], row_values.read_rows(found))
            except Exception:                        # a type we can't read. Rather copied once too often than never
                hit = cascades.UPDATE, finder.columns(parent)
        else:
            hit = finder.find(parent, event.raw)
        if hit and (parent, *hit) not in self.noted:
            self.noted.add((parent, *hit))
            self._keep(cascades.note(event, parent, *hit))

    def _note_statement(self, event: binlog.Event, sql: bytes) -> None:
        """The same for a session that logs statements instead of rows. What it did to a watched table isn't known, so everything that
        follows that table may be out of date. The statement isn't saved: it can have values of that table."""
        for schema, table in sorted(self.collector.watching):
            if binlog.concerns(sql, schema, {table}):
                for hit in ((cascades.DELETE, ()), (cascades.UPDATE, self.collector.finder.columns((schema, table)))):
                    if ((schema, table), *hit) not in self.noted:
                        self.noted.add(((schema, table), *hit))
                        self._keep(cascades.note(event, (schema, table), *hit))

    def _decode(self, event: binlog.Event):
        """The library's event, or None if it can't be read."""
        if self._described != self.spool.head.description:
            self._described = self.spool.head.description
            self._decoder = row_values.Decoder(bytes.fromhex(self._described))
        try:
            return self._decoder.event(event.raw)
        except Exception:                            # then _note takes the safe side
            return None

    def _keep(self, event: binlog.Event) -> None:
        """Save an event, after those that began the transaction."""
        self.rows = self.rows or event.kind != binlog.NOTE
        for raw in self.waiting:
            self.spool.add(raw)
        self.waiting = []
        self.spool.add(event.raw)
        self.kept = event
        self.written += event.size
        if self.written - self.looked > ROOM_BYTES:
            self.looked = self.written
            self.collector.check_room(self.written)

    def _done(self, begins_at: int, event: binlog.Event) -> None:
        """A transaction, or something between two, is complete."""
        # MySQL can't be asked for a place beyond 4 GB in a file: then the transaction that crossed it is read again.
        place, start = self._place(self.offset), self.offset if self.start is None else self.start
        reachable = next((o for o in (self.offset, start) if o < binlog.REACHABLE), None)
        resume = self.spool.resume if reachable is None else self._place(reachable)
        if self.written:
            if self.kept is not event:               # how it ended
                self.spool.add(event.raw)
            self.spool.commit(self._place(begins_at), place, resume, event.time)
        else:
            self.spool.skip(place, resume)
        self._forget()
        if self.spool.full and self.offset < binlog.REACHABLE:          # a file must begin at a place MySQL can be asked for
            head = self.spool.head
            self._new_file(place, head.created, head.description)
        self.collector.tick(event.time)
