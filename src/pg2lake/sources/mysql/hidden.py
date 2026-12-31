"""Changes that MySQL's log doesn't have, because an administrator turned logging off for their own session (SET sql_log_bin = 0).

Nothing in the log shows it, so there are two other places to look, and neither names the changed tables:
    open sessions   while the session is open, MySQL shows that its logging is off. Asked every second, or as often as the user wants
    statistics      MySQL counts the kinds of statements that were run, and when. That stays when the session is gone, until the
                    statistics are emptied or MySQL restarts. They miss a SET in a stored procedure or a prepared statement, and
                    can be turned off or full: then the user is told

Whether a copy is wrong is only known after comparing it (`pg2lake verify`).
"""

import threading
import time
from dataclasses import asdict
from datetime import UTC

import pymysql

from ..changes import Check
from . import replication

STATISTICS_S = 300                           # how often the statistics are read. A new time is also told at most this often
SILENCE_S = 30                               # a connection that says nothing for this long is dead
LONGEST_WAIT_S = 60                          # between two tries to connect
CONNECTIONS = 8                              # a login that may have fewer at once gets no connection only for looking. `verify` while
                                             # replication runs took 6 with it, and a page or a command may be open as well
DIGEST_BYTES = 64                            # of a statement that MySQL has to keep for us to know it. Tried: the longest usual form of the SET
                                             # fits, also after another setting
SAY = "Changes made with logging off don't reach the copy"

_DIGESTS = "performance_schema.events_statements_summary_by_digest"
_NOT_ALLOWED = {1044, 1142, 1143}
_TOO_MANY = {1203, 1226}                     # this login has all the connections that it may have


# ---------------------------------------------------------------- asking MySQL

def open_sessions(conn) -> int:
    """How many sessions have logging turned off now. Session by session, because MySQL then only looks up this one variable: with 500
    sessions that took 12 ms instead of 19 (8.4)."""
    return replication._rows(conn, "SELECT COUNT(*) FROM performance_schema.threads t STRAIGHT_JOIN performance_schema.variables_by_thread v "
                                   "ON v.thread_id = t.thread_id WHERE t.processlist_id IS NOT NULL AND v.variable_name = 'sql_log_bin' "
                                   "AND v.variable_value = 'OFF'")[0][0]


def last_change(conn) -> tuple[float, float] | None:
    """When a session last turned logging off or on, as the statistics have it, in seconds since 1970: by MySQL's clock, which tells
    whether it is the same one as before, and by this computer's, which can differ. The second is a little too early, never too late."""
    asked = time.time()
    last, now = replication._rows(conn, f"SELECT MAX(UNIX_TIMESTAMP(last_seen)), UTC_TIMESTAMP(6) FROM {_DIGESTS} "
                                        "WHERE LOWER(digest_text) LIKE 'set %sql_log_bin%' AND count_star > sum_errors")[0]
    return None if last is None else (float(last), min(asked, asked - (now.replace(tzinfo=UTC).timestamp() - float(last))))


def few_connections(conn) -> str:
    """Why there is no connection only for looking, if this login may have few at once. MySQL's answer is right at any time, also after
    the limit was changed."""
    limit = replication._rows(conn, "SELECT @@SESSION.max_user_connections")[0][0]
    return "" if not limit or limit >= CONNECTIONS else (
        f"this login may have only {limit} connections at once, so open sessions are looked for only every {STATISTICS_S // 60} minutes. "
        f"An administrator can allow it {CONNECTIONS} or more (MAX_USER_CONNECTIONS)")


def everything(conn) -> tuple[int | None, tuple[float, float] | None, str]:
    """(open_sessions, last_change, why one of them may be missing something, with what to do). No sessions (None) if this login may
    not ask."""
    sessions, last, blind = _ask(conn)
    return sessions, last, blind if sessions is None else ". ".join(filter(None, (few_connections(conn), blind)))


def _ask(conn) -> tuple[int | None, tuple[float, float] | None, str]:
    """everything, without the limit of connections."""
    sessions = last = None
    try:
        if not replication._rows(conn, "SELECT @@performance_schema")[0][0]:
            return None, None, ("performance_schema is turned off in MySQL. An administrator can set performance_schema = ON in MySQL's "
                                "configuration, which needs a restart")
        sessions = open_sessions(conn)
        last = last_change(conn)
        return sessions, last, _gap(conn)
    except pymysql.err.MySQLError as error:
        if error.args[0] not in _NOT_ALLOWED:
            raise
    user, host = replication._rows(conn, "SELECT CURRENT_USER()")[0][0].rsplit("@", 1)
    return sessions, last, ("this login may not read MySQL's statistics. An administrator can run "
                            f"GRANT SELECT ON performance_schema.* TO '{user}'@'{host}';")


def _gap(conn) -> str:
    """Why the statistics may not have a statement: they are turned off, or full. Empty if all is well."""
    def turn_on(table: str, name: str) -> str:
        """The command for a switch that is off."""
        return (f"MySQL's statistics of statements are turned off. An administrator can run UPDATE performance_schema.{table} "
                f"SET ENABLED = 'YES' WHERE NAME = '{name}';")

    size, length = replication._rows(conn, "SELECT @@performance_schema_digests_size, @@max_digest_length")[0]
    if not size or not length:
        name = "max_digest_length" if size else "performance_schema_digests_size"
        return (f"MySQL's statistics of statements are turned off ({name} is 0). An administrator can change that in MySQL's "
                "configuration, which needs a restart")
    # What is cut off before the name of the variable can't be recognised. Two settings limit it, and the smaller one counts.
    in_table = replication._rows(conn, "SELECT @@performance_schema_max_digest_length")[0][0]
    if min(length, in_table) < DIGEST_BYTES:
        name = "max_digest_length" if length <= in_table else "performance_schema_max_digest_length"
        return (f"MySQL's statistics keep only the first {min(length, in_table)} bytes of a statement ({name}), too few to recognise this one. "
                f"An administrator can set it to {DIGEST_BYTES} or more (1024 by default) in MySQL's configuration, which needs a restart")
    for table, names in (("setup_consumers", "'global_instrumentation', 'statements_digest'"), ("setup_instruments", "'statement/sql/set_option'")):
        if off := replication._rows(conn, f"SELECT name FROM performance_schema.{table} WHERE name IN ({names}) AND enabled = 'NO' ORDER BY name"):
            return turn_on(table, off[0][0])
    everyone, not_these = replication._rows(conn, "SELECT COALESCE(SUM(enabled = 'YES' AND host = '%' AND user = '%'), 0), "
                                                  "COALESCE(SUM(enabled = 'NO'), 0) FROM performance_schema.setup_actors")[0]
    if not everyone or not_these:
        return ("MySQL's statistics leave out the statements of some users. An administrator can see and change that in "
                "performance_schema.setup_actors")
    # What has no room of its own is counted in one row without a name, which goes away when the table is emptied. The counter
    # Performance_schema_digest_lost stays.
    if replication._rows(conn, f"SELECT 1 FROM {_DIGESTS} WHERE digest IS NULL LIMIT 1"):
        return (f"MySQL's statistics are full: they have room for {size:,} kinds of statements, and new kinds aren't recorded. An administrator "
                "can raise performance_schema_digests_size, which needs a restart, or empty them, also for other tools that use them: "
                f"TRUNCATE TABLE {_DIGESTS};")
    return ""


def count_text(sessions: int) -> str:
    """How many have it turned off."""
    return "1 open session has logging turned off now" if sessions == 1 else f"{sessions} open sessions have logging turned off now"


def check(conn) -> Check:
    """Does somebody make changes that the log doesn't have? For the setup, so it only knows about this moment and before."""
    name = "changes hidden from the log"
    try:
        sessions, last, blind = everything(conn)
    except pymysql.err.MySQLError as error:
        sessions, last, blind = None, None, f"MySQL answered: {error.args[-1]}"
    found = count_text(sessions) if sessions else "Someone has turned logging off or on for a session since MySQL started" if last else ""
    warnings = [f"{found} (sql_log_bin). {SAY}. If that happens after the first copy, copy the tables again"] if found else []
    if blind:
        warnings.append(f"Sessions that turn logging off (sql_log_bin = 0) may go unnoticed. {SAY}. The reason: {blind}")
    detail = (count_text(sessions) if sessions else "logging was turned off or on for a session before" if last else
              "can't be checked" if sessions is None else "none seen, but some may be missed" if blind else "none seen")
    return Check(name, True, detail, warning=" ".join(warnings))


# ---------------------------------------------------------------- while replication runs

class Watch:
    """Keeps looking, on a connection and in a thread of its own, because the collector can be busy with one large transaction for a
    long time. If the login may have only few connections, it leaves that to the collector, which asks on its own ones every few minutes.
    What is found goes into the collector's status, in the fields that begin with hidden_. So does that looking fails."""

    def __init__(self, settings, status, since: float, every_s: float):
        """`since`: when the first copy was made; before that nothing matters. `every_s` may be changed at any time."""
        self.settings, self.status, self.since, self.every_s = settings, status, since, every_s
        self._lock, self._ended = threading.Lock(), threading.Event()
        self._thread = threading.Thread(target=self._run, name="pg2lake-mysql-hidden", daemon=True)
        self._open, self._may_ask, self._last, self._seen = False, True, 0.0, status.hidden_seen
        self._sparing = False                        # few connections: only look_along() looks
        self._read = self._told = float("-inf")
        self._asked = self._sessions_of = self._statistics_of = 0         # looks are numbered: which one began last, and whose answers we have

    def start(self) -> None:
        """Begin."""
        self._thread.start()

    def close(self) -> None:
        """End, and tell what wasn't told yet. A thread that waits for a dead connection isn't waited for."""
        self._ended.set()
        if self._thread.is_alive():
            self._thread.join(2)
        with self._lock:
            if self._last > (self.status.hidden_at or 0):
                self.status.hidden_at = self._last
            self.status.hidden_seen = self._seen
            self.status.hidden_sessions = 0          # nobody looks any more
            self.status.hidden_failing, self.status.hidden_error = None, ""

    def copy_of_status(self) -> dict:
        """The status for saving, never in the middle of a change of ours: hidden_seen without its hidden_at would lose a warning if we were
        killed then."""
        with self._lock:
            return asdict(self.status)

    def look_along(self, conn) -> None:
        """Ask for everything on a connection that the collector has for a moment. Never an error: saving the log matters more."""
        try:
            self.look(conn, True)
        except Exception as error:
            self.missed(error)
        else:
            if self._sparing:
                self._note(None)

    def missed(self, error: Exception) -> None:
        """The collector couldn't ask. That only matters if nobody else does."""
        if self._sparing:
            self._note(error)

    def look(self, conn, all_of_it: bool = False) -> None:
        """Ask for the open sessions, and for the statistics if it is time or `all_of_it` is wanted. The collector can ask at the same
        time, on another connection, so an answer is only used if there is none yet from a look that began later."""
        now, last, blind = time.monotonic(), None, None
        with self._lock:
            self._asked += 1
            number = self._asked
        if all_of_it or now - self._read >= STATISTICS_S:
            self._sparing = bool(few_connections(conn))
            sessions, last, blind = everything(conn)
        elif self._may_ask:
            sessions = open_sessions(conn)
        else:
            return
        with self._lock:                             # not while asking: that can take long on a dead connection
            if self._ended.is_set():
                return
            if blind is not None and number > self._statistics_of:
                self._statistics_of = number
                self._read, self._may_ask, self.status.hidden_blind = now, sessions is not None, blind
            else:
                last = None
            newest = number > self._sessions_of
            self._sessions_of = max(number, self._sessions_of)
            self._see(sessions or 0 if newest else None, last)

    def _see(self, sessions: int | None, last: tuple[float, float] | None) -> None:
        """Take note of what was found; None for what isn't known. A session that stays open counts when it is first seen and when it is
        gone, so that it is told twice and not every second. What the statistics have counts once, however often it is read."""
        at = 0.0
        if last and last[0] != self._seen:
            self._seen, at = last
        if sessions is not None:
            if bool(sessions) != self._open:
                self._open, at = bool(sessions), max(at, time.time())
            self.status.hidden_sessions = sessions
        if at > self.since:
            self._last = max(self._last, at)
        if self._last > (self.status.hidden_at or 0) and time.monotonic() - self._told >= STATISTICS_S:
            self.status.hidden_at, self._told = self._last, time.monotonic()
        if self._last <= (self.status.hidden_at or 0):                    # else it would be forgotten if we were killed now
            self.status.hidden_seen = self._seen

    def _note(self, error: Exception | None) -> None:
        """Looking failed, or worked again (None)."""
        with self._lock:
            if self._ended.is_set():
                return
            if error is None:
                self.status.hidden_failing, self.status.hidden_error = None, ""
                return
            by_mysql = isinstance(error, pymysql.err.MySQLError) and error.args
            self.status.hidden_error = str(error.args[-1]) if by_mysql else f"{type(error).__name__}: {error}"
            self.status.hidden_failing = self.status.hidden_failing or time.time()
            self.status.hidden_sessions = 0          # not known any more

    def _run(self) -> None:
        """Look again and again, and connect again when needed. No error may end it: nobody would notice that it stopped."""
        tries, wait_s = 0, None
        while not self._wait(wait_s):
            if self._sparing:
                wait_s = 1
                continue
            try:
                with replication.connect(self.settings, SILENCE_S) as conn:
                    while not self._sparing:
                        self.look(conn)
                        self._note(None)
                        tries = 0
                        if not self._sparing and self._wait():
                            return
                wait_s = 1
            except Exception as error:
                self._note(error)
                # Trying a wrong password again and again can lock the account, and a connection too many can be what others need.
                rarely = error.args and error.args[0] in replication.ONLY_A_PERSON | _TOO_MANY
                wait_s, tries = STATISTICS_S if rarely else min(LONGEST_WAIT_S, 2 ** tries), min(tries + 1, 10)

    def _wait(self, wait_s: float | None = None) -> bool:
        """Wait, by default until the next look is due. True if it was told to end."""
        began = time.monotonic()
        while (left := (self.every_s if wait_s is None else wait_s) - (time.monotonic() - began)) > 0:
            if self._ended.wait(min(1, left)):
                return True
        return self._ended.is_set()
