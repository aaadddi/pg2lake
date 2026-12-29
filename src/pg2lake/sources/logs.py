"""Picks the module that reads a source's log, by `Settings.kind`. Everything in cdc/ reaches the source only through it.

Adding a kind means one module and one line in LOGS. Each module provides these. `conn` is what its connect() gives, `p` the
state.Pipeline, and positions are whole numbers that only go up:

    CONNECTION_ERRORS                          exceptions that mean the source can't be reached now: a schedule tries again
    connect(settings)                          context: a connection to the source
    check(conn, schema, tables)                everything replication needs, as [Check]. Reads only
    describe_table(conn, schema, table)        the Table. Reads only
    plan(conn, schema, p, name, others)        write in `p` what prepare() will create and change. `others` are the plans of the
                                               connection's other replications. Changes nothing, so `p` can be saved first
    prepare(conn, schema, p)                   create and change it
    undo(conn, schema, p)                      take back what prepare() and first_snapshot() did, also if they were cut short
                                               or never began because plan() failed
    first_snapshot(settings, conn, p)          context: (position, the source's clock, DuckDB connection). The last one shows the
                                               source, attached as `src`, exactly at that position, in a transaction that is
                                               already open
    current_position(conn)                     (position, the source's clock in seconds since 1970): all before it can be read
    check_log(conn, schema, p)                 LogBroken if changes were lost, ReadElsewhere if something else has read them
    check_table(conn, schema, p, table)        LogBroken if changes to this table can no longer be matched
    read_round(conn, p, until, limit=None)     (position, message, original bytes) of the next whole transactions, up to `until`.
                                               Messages are those of changes.py. Reading again gives the same ones.
                                               ReadElsewhere, at the end, if they may not be all that follow p.position
    confirm(conn, p, position)                 everything before `position` is stored in the copies: the source may delete it.
                                               `p` is saved with that position first, so the source is never ahead of it
    status(conn, p)                            the LogStatus
    present_moment(settings, table, left)      context: (position, snapshot, dsn) of now, for `verify`. Connect with the dsn and
                                               call adopt() to see it. left() gives the seconds that remain. May raise TooSlow
    adopt(con, snapshot)                       begin a transaction on a DuckDB connection that shows this snapshot of `src`
    converter(type_name, type_id)              how a value from the log becomes the text the copy expects; None: as it is
    decode(raw)                                the message in these original bytes, to show it again later
    position_text(position), position_number(text)      a position the way the source writes it, and back
"""

from .postgres import log as postgres_log

LOGS = {"postgres": postgres_log}


def of(settings):
    """The log module for these settings."""
    return get(settings.kind)


def get(kind: str):
    """The log module for a kind, or an error that names the ones that exist."""
    try:
        return LOGS[kind]
    except KeyError:
        raise ValueError(f"No log reader for {kind!r}, only for {', '.join(LOGS)}") from None
