"""MySQL's binlog, as sources/logs.py describes it. So far the first copy; reading changes comes next, and until then this
module isn't in logs.LOGS.

MySQL has nothing like Postgres's slot, which gives a position and the snapshot that belongs to it. So the tables are locked
against writes for a few milliseconds, in which a second session opens its snapshot and the first asks for the position.
"""

from contextlib import contextmanager

import duckdb
import pymysql

from ...connection.duck import connect_with_source
from ..changes import LogStatus
from . import binlog, replication
from .binlog import position, position_number, position_text
from .replication import CONNECTION_ERRORS, check, connect, describe_table

__all__ = ["CONNECTION_ERRORS", "check", "connect", "describe_table", "position_number", "position_text"]

# While LOCK TABLES waits for a long transaction, all later writes to the table wait behind it. So it gives up soon.
LOCK_WAIT_S = 5
LONG_COPY_S = 7 * 86400                      # how long a connection may sit idle while tables are copied
_LOCK_TIMEOUT, _TABLE_CHANGED = 1205, "Table definition has changed"


def current_position(conn) -> tuple[int, float]:
    """(end of the binlog, MySQL's clock in seconds since 1970)."""
    clock = replication._rows(conn, "SELECT UNIX_TIMESTAMP(SYSDATE(6))")[0][0]
    return position(*replication.log_end(conn)), float(clock)


# ---------------------------------------------------------------- setting up and removing

def plan(conn, schema: str, p, name: str, others: list) -> None:
    """Note which server and which log the positions belong to: on another server they mean something else."""
    p.server = replication._rows(conn, "SELECT @@server_uuid")[0][0]
    p.log_name = replication.log_end(conn)[0].rsplit(".", 1)[0]


def prepare(conn, schema: str, p) -> None:
    """Nothing: check() has made sure that the binlog has everything."""


def undo(conn, schema: str, p) -> None:
    """Nothing was created on the server."""


@contextmanager
def first_snapshot(settings, conn, p):
    """Lock the tables for a moment, in which both the snapshot is opened and the position is read."""
    con = connect_with_source(settings, read_only=False)       # _open_reader makes MySQL itself refuse changes
    try:
        _open_reader(con)
        with conn.cursor() as cursor:
            cursor.execute("SET SESSION wait_timeout = %s", [LONG_COPY_S])
        with _locked(conn, settings.schema, p.tables):
            _send(con, f"SELECT 1 FROM {_name(settings.schema, p.tables[0])} LIMIT 1")          # opens the snapshot, of all tables
            start, clock = current_position(conn)
        if binlog.split(start)[1] >= binlog.REACHABLE:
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


def status(conn, p) -> LogStatus:
    """Nothing reads the changes yet. MySQL is never told what was stored, so it can't say whether another copy of the project
    has read on (`confirmed` stays 0)."""
    return LogStatus("not read yet", None)


@contextmanager
def _locked(conn, schema: str, tables: list[str]):
    """Keep all tables from being written to until the block ends. First waits until open changes to them are finished."""
    with conn.cursor() as cursor:
        cursor.execute("SET SESSION lock_wait_timeout = %s", [LOCK_WAIT_S])
        try:
            cursor.execute("LOCK TABLES " + ", ".join(f"{_name(schema, t)} READ" for t in tables))
        except pymysql.err.OperationalError as error:
            if error.args[0] != _LOCK_TIMEOUT:
                raise
            raise ValueError(f"A long transaction is using one of the tables, so they can't be locked for a moment "
                             f"(waited {LOCK_WAIT_S} seconds). Try again when it has finished.") from None
        try:
            yield
        finally:
            cursor.execute("UNLOCK TABLES")


def _name(schema: str, table: str) -> str:
    """A table's full name the way MySQL takes it."""
    return f"{replication._quote(schema)}.{replication._quote(table)}"
