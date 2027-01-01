"""MySQL's binlog, as sources/logs.py describes it. Its changes are saved on this computer all the time (collector.py), and
applied from there (messages.py).

MySQL has nothing like Postgres's slot, which gives a position and the snapshot that belongs to it. So the tables are locked
against writes for a few milliseconds, in which a second session opens its snapshot and the first asks for the position.
"""

import time
from contextlib import ExitStack, contextmanager
from dataclasses import replace

import duckdb
import pymysql

from ...connection.duck import connect_with_source
from ..changes import Check, Delete, Insert, LogBroken, LoginRefused, LogStatus, LogTexts, LogWaits, Present, TooSlow, Truncate, Update
from . import binlog, cascades, collector, messages, replication, row_values, spool
from .binlog import position, position_number, position_text
from .replication import CONNECTION_ERRORS, connection_failed, describe_table, schemas, visible_tables

__all__ = ["CONNECTION_ERRORS", "check", "connect", "connection_failed", "describe_table", "position_number", "position_text", "schemas",
           "visible_tables"]

# While LOCK TABLES waits for one table, because of a long transaction, writes to those it has locked already must wait. So it gives up
# soon. With a single table nobody has to wait for that (tested, MySQL 8.0 to 9.6).
LOCK_WAIT_S = 5
SAVES_LOG = True
LOGS_ALL_CHANGES = False                     # not those that foreign keys make, before 9.6
SHOWS_ALL_TABLES = False                     # not those on which this user has no right at all
CAN_HIDE_CHANGES = True                      # with SET sql_log_bin = 0: see hidden.py
READY_MADE_PUBLICATION = False
TEXTS = LogTexts(
    log="binlog",
    about="MySQL writes every change to this log. It deletes the log by age, whether or not it was read, so pg2lake saves the changes of "
          "the replicated tables on this computer until they are applied.",
    copying="Locking the tables for a moment, then copying them…",
    creates="This locks the tables against writes for a moment, for at most a few seconds, and then copies them. Nothing is created in "
            "MySQL. Afterwards the schedule must keep running: MySQL deletes its log after a time, and changes that it deletes while "
            "nothing runs here are lost.",
    since="It includes the changes to other tables and databases.",
    kept="Changes saved here",
    kept_help="Disk space on this computer for changes that aren't applied yet. This is the replication with the most.",
    stopped="MySQL deletes its log after a time, and changes that it deletes before you start it again are lost.",
    ends="The changes saved on this computer are deleted. Nothing changes in MySQL.",
    removes="Deletes the changes that are saved on this computer. Nothing changes in MySQL.",
    keep="Otherwise its schedule could no longer be stopped here.",
    sends="MySQL sends every changed row with all its old and new values. The old values shown in \"before\" come from the copy, so the "
          "two can be compared.",
    sends_rows="MySQL sends every changed row with all its old and new values.",
    unlogged="MySQL doesn't log what foreign keys change in some of these tables. They are then copied again as a whole, which reads "
             "every row. At once the first time, then at most this often.")
WATCH_S = 15                                 # how long the collector gets to follow a new foreign key
READY_S = 10                                 # applying waits this long for the newest changes to be saved, then takes what is there
LONGEST_READY_S = 600                        # and this long if there is nothing yet, such as during one large transaction
LONG_COPY_S = 7 * 86400                      # how long a connection may sit idle while tables are copied
_LOCK_TIMEOUT, _WAITED_TOO_LONG, _TABLE_CHANGED = 1205, "Lock wait timeout exceeded", "Table definition has changed"


class _TableBusy(ValueError):
    """The tables couldn't be locked in time."""


class _TableChanging(_TableBusy):
    """An ALTER TABLE or the like came between the lock and the snapshot. It can go on now, and the next try waits for it."""


@contextmanager
def connect(settings, silence_s: float | None = None):
    """A connection. A wrong password is an error that isn't tried again, because that could lock the account."""
    with ExitStack() as held:
        try:
            conn = held.enter_context(replication.connect(settings, silence_s))
        except pymysql.err.OperationalError as error:
            if error.args[0] in replication.ONLY_A_PERSON:
                raise LoginRefused(f"MySQL doesn't let pg2lake in: {error.args[-1]}") from None
            raise
        yield conn


def check(conn, schema: str, tables: list[str], publication: str = "") -> list[Check]:
    """Everything replication needs. MySQL has no publications."""
    return replication.check(conn, schema, tables)


def setup_sql(conn, schema: str, tables: list[str], publication: str = "") -> tuple[list[str], str]:
    """The commands of the checks that aren't met."""
    return replication.setup_sql(conn, schema, tables), ""


def undo_sql(settings, p) -> list[str]:
    """Nothing: replication creates nothing in MySQL."""
    return []


def current_position(conn) -> tuple[int, float]:
    """(end of the binlog, MySQL's clock in seconds since 1970)."""
    clock = replication._rows(conn, "SELECT UNIX_TIMESTAMP(SYSDATE(6))")[0][0]
    return position(*replication.log_end(conn)), float(clock)


# ---------------------------------------------------------------- setting up and removing

def plan(conn, schema: str, p, name: str, others: list) -> None:
    """Note which server and which log the positions belong to: on another server they mean something else."""
    p.server, names = replication._rows(conn, "SELECT @@server_uuid, @@lower_case_table_names")[0]
    p.any_case = int(names) != 0
    p.log_name = replication.log_end(conn)[0].rsplit(".", 1)[0]


def prepare(conn, schema: str, p) -> None:
    """Nothing: check() has made sure that the binlog has everything."""


def undo(settings, conn, p) -> None:
    """Delete the saved log. Nothing was created on the server."""
    collector.end_all(settings.warehouse)


@contextmanager
def first_snapshot(settings, conn, p):
    """Lock the tables for a moment, in which both the snapshot is opened and the position is read. Copying can take longer than
    MySQL keeps its log, so meanwhile the changes are saved already."""
    with _snapshot(settings, conn, p.tables) as (start, clock, con), collecting(settings, replace(p, position=start)) as saving:
        yield start, clock, con
    # Anything else that ended it can still be solved, and `cdc run` says so. But then this copy could never be continued.
    if saving and isinstance(saving.error, collector.LogLost):
        raise LogBroken(f"While the tables were copied: {saving.error}")


@contextmanager
def new_snapshot(settings, conn, p, tables: list[str]):
    """The same for some of the tables, later. The log is being saved already."""
    rules, ends = cascades.version(p.cascades), time.monotonic() + WATCH_S
    # What happens to a parent after the snapshot must be noted, so the collector has to follow the same foreign keys before.
    while not (s := collector.status(settings.warehouse)) or s.rules != rules:
        if time.monotonic() > ends:
            raise ValueError("MySQL's log isn't being saved right now")
        time.sleep(0.05)
    with _snapshot(settings, conn, tables) as found:
        yield found


@contextmanager
def _snapshot(settings, conn, tables: list[str], wait_s: float = LOCK_WAIT_S, to_continue: bool = True):
    """(position, MySQL's clock, DuckDB connection that shows the tables exactly there). `wait_s`: how long to wait for the lock.
    `to_continue`: the log will be read from there on."""
    con = connect_with_source(settings, read_only=False)       # _open_reader makes MySQL itself refuse changes
    try:
        _open_reader(con)
        with conn.cursor() as cursor:
            cursor.execute("SET SESSION wait_timeout = %s", [LONG_COPY_S])
        # An ALTER TABLE that comes after the lock waits for it, and the reader would wait behind that. Until it gives up, nobody can write.
        _send(con, "SET SESSION lock_wait_timeout = 1")
        with _locked(conn, settings.schema, tables, wait_s):
            try:
                _send(con, f"SELECT 1 FROM {_name(settings.schema, tables[0])} LIMIT 1")          # opens the snapshot, of all tables
            except duckdb.Error as error:
                if _WAITED_TOO_LONG not in str(error):
                    raise
                raise _TableChanging("Another session began to change one of the tables just now, such as with ALTER TABLE. Try again when "
                                 "it has finished.") from None
            start, clock = current_position(conn)
        _send(con, "SET SESSION lock_wait_timeout = DEFAULT")
        if to_continue and binlog.split(start)[1] >= binlog.REACHABLE:
            raise ValueError("MySQL's newest binlog file is larger than 4 GB, and the log can't be asked for from there. "
                             "Run FLUSH BINARY LOGS; and try again.")
        yield start, clock, con
    except duckdb.Error as error:
        if _TABLE_CHANGED not in str(error):
            raise
        raise ValueError("A table was changed while it was being copied, such as with ALTER TABLE or TRUNCATE. "
                         "Try again when that is done.") from None
    finally:
        con.close()


def _open_reader(con) -> None:
    """Make DuckDB's MySQL session keep one moment for all its reads, whatever the server's settings are. With the isolation
    level READ COMMITTED, every query would show a newer state.

    DuckDB has started a transaction already, which keeps its level, and START TRANSACTION can't be sent through DuckDB.
    So that one is ended, and without autocommit the next query starts a new one, with the new level."""
    con.execute("BEGIN")
    _send(con, "SET SESSION transaction_isolation = 'REPEATABLE-READ', SESSION transaction_read_only = 1, "
               f"SESSION net_write_timeout = 3600, SESSION wait_timeout = {LONG_COPY_S}, SESSION autocommit = 0")
    _send(con, "COMMIT")


def _send(con, statement: str) -> None:
    """Run a statement on the MySQL session of DuckDB's open transaction."""
    con.execute("CALL mysql_execute('src', ?)", [statement]).fetchall()


@contextmanager
def _locked(conn, schema: str, tables: list[str], wait_s: float):
    """Keep all tables from being written to until the block ends. First waits until open changes to them are finished: _TableBusy if
    that takes over `wait_s` (whole seconds, at least one)."""
    wait_s = max(1, int(wait_s))
    with conn.cursor() as cursor:
        cursor.execute("SET SESSION lock_wait_timeout = %s", [wait_s])
        try:
            cursor.execute("LOCK TABLES " + ", ".join(f"{_name(schema, t)} READ" for t in tables))
        except pymysql.err.OperationalError as error:
            if error.args[0] != _LOCK_TIMEOUT:
                raise
            raise _TableBusy(f"A long transaction is using one of the tables, so they can't be locked for a moment "
                             f"(waited {wait_s} seconds). Try again when it has finished.") from None
        try:
            yield
        finally:
            cursor.execute("UNLOCK TABLES")


def _name(schema: str, table: str) -> str:
    """A table's full name the way MySQL takes it."""
    return f"{replication._quote(schema)}.{replication._quote(table)}"


# ---------------------------------------------------------------- reading

@contextmanager
def collecting(settings, p, wait_s: float = 2):
    """Save the log in a thread of its own, unless another process does."""
    if wait_s <= 2 and collector.active(settings.warehouse):
        yield None
        return
    saving = collector.Collector(settings, p)
    saving.start(wait_s)
    try:
        yield saving
    finally:
        saving.stop()


def readable(settings, p, until: int, deadline: float | None = None) -> int:
    """Wait until everything up to `until` is saved. If that takes long, or there is no more room, a part will do: applying it
    makes room."""
    began, waited = time.time(), time.monotonic()
    while True:
        s, is_alive = collector.status(settings.warehouse), collector.active(settings.warehouse)
        waited_s = time.monotonic() - waited
        fresh = s and is_alive and s.updated >= began       # said by a collector that knows the server as it is now
        if s and s.state == collector.STOPPED and s.message and not is_alive:
            if s.lost:
                raise LogBroken(s.message)
            raise collector.NeedsHelp(s.message)
        if fresh and s.position >= until:
            return until
        if fresh and s.position > p.position and (waited_s > READY_S or s.state == collector.FULL):
            return s.position
        if fresh and s.state == collector.FULL:
            raise LogWaits(s.message)
        too_late = deadline is not None and time.monotonic() > deadline
        if too_late or waited_s > (LONGEST_READY_S if fresh and s.state == collector.COLLECTING else READY_S):
            raise LogWaits("MySQL's log isn't saved up to now yet" + (f": {s.message}" if s and s.message else ""))
        time.sleep(0.05)


def check_log(settings, conn, p) -> None:
    """Is it still the same server? The collector finds everything else."""
    if replication._rows(conn, "SELECT @@server_uuid")[0][0] != p.server:
        raise LogBroken("Another MySQL server answers now, such as after a failover or a restored backup. Positions in its log "
                        "mean something else")


def check_restart(settings, conn, p) -> None:
    """MySQL may have deleted its log meanwhile. Nothing can be saving it now."""
    try:
        collector.check_restart(settings, p, conn)
    except collector.LogLost as error:
        raise LogBroken(str(error)) from None


def check_table(conn, schema: str, p, table: str) -> None:
    """Rows are found in the copy by the primary key it had at the first copy."""
    if describe_table(conn, schema, table).keys != p.keys[table]:
        raise LogBroken(f"The primary key of {table} changed")


def unlogged(settings, conn, p) -> tuple[list[dict], dict[str, str]]:
    """The foreign keys that can change replicated tables without a trace in the log. A new one from a table that isn't replicated
    wasn't watched until now, so what is below it may be out of date already."""
    if replication.logs_cascades(conn):
        return [], {}
    rules, _ = cascades.read(conn, settings.schema, p.tables)
    missed = {}
    for rule in rules:
        parent = tuple(rule["parent"])
        if rule not in p.cascades and parent in cascades.outside([rule], settings.schema, p.tables):
            why = f"it has a new foreign key that leads to {cascades.name_of(parent, settings.schema)}"
            missed |= {t: why for db, t in cascades.below(rules, [rule["child"]]) if db == settings.schema and t in p.tables}
    return rules, missed


def read_round(settings, conn, p, until: int, limit: int | None = None):
    """From the saved log. MySQL isn't asked."""
    return messages.read(collector.folder(settings.warehouse), settings.schema, p, until, limit)


def confirm(settings, conn, p, position: int) -> None:
    """Delete the saved files before `position`."""
    spool.delete_before(collector.folder(settings.warehouse), position)


def status(settings, conn, p) -> LogStatus:
    """How the saved log is doing. MySQL keeps its own for a time that doesn't depend on us, and is never told what was stored, so
    it can't say whether another copy of the project has read on (`confirmed` stays 0)."""
    s = collector.status(settings.warehouse)
    if s is None:
        return LogStatus(collector.STOPPED, None, saved_bytes=0, limit_bytes=p.log_limit)
    state = LogStatus.LOST if s.lost else s.state if collector.active(settings.warehouse) else collector.STOPPED
    return LogStatus(state, None, saved_bytes=spool.size(collector.folder(settings.warehouse)), limit_bytes=p.log_limit,
                     why_lost=s.message if s.lost else "")


def behind(conn, p, now: int) -> int:
    """Bytes in the binlog files from p.position to `now`, of all databases on the server."""
    (first, start), (last, end) = binlog.split(p.position), binlog.split(now)
    if first >= last:
        return max(0, end - start)
    sizes = {int(row[0].rsplit(".", 1)[1]): int(row[1]) for row in replication._rows(conn, "SHOW BINARY LOGS")}
    return max(0, sizes.get(first, start) - start) + sum(size for n, size in sizes.items() if first < n < last) + end


def warnings(settings) -> dict[str, str]:
    """What the collector found."""
    s = collector.status(settings.warehouse)
    return collector.warnings(s, time.time()) if s else {}


def converter(type_name: str, type_id: int):
    """row_values.py gives every value the way the copy expects it."""


def decode(raw: bytes, description: bytes, operation: str):
    """The change in the bytes of one row, read again by the code that replication uses; or a TRUNCATE. None without a description."""
    if operation == "truncate":
        return Truncate(())
    if not description:
        return None
    old, new = row_values.decode_row(raw, description, operation)
    return Insert(0, new) if old is None else Delete(0, old) if new is None else Update(0, old, new)


def column_names(description: bytes) -> list[str]:
    """The names of the columns in a description, in the order of decode()'s values."""
    return row_values.names_in(description) if description else []


# ---------------------------------------------------------------- one moment, for verify

@contextmanager
def present_moment(settings, table: str, left):
    """The table is locked against writes for about a millisecond, as for the first copy. Until the block ends, only ALTER TABLE, TRUNCATE
    and the like must wait, and what comes after them."""
    with ExitStack() as held:
        conn = held.enter_context(connect(settings))
        while True:
            try:
                now, _, con = held.enter_context(_snapshot(settings, conn, [table], left(), to_continue=False))
                break
            except _TableChanging:
                if left() > 1:
                    continue
            except _TableBusy:
                pass
            raise TooSlow(f"another session has had a transaction with changes to {table} open all this time, is changing the table itself, "
                          "or writes to it without a pause") from None
        yield Present(now, settings.dsn, con=con)


def adopt(con, snapshot: str) -> None:
    """MySQL can't show the same snapshot to another session: Present has the connection that does."""
    raise ValueError("MySQL can't show the same snapshot to another session")
