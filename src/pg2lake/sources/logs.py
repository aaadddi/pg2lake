"""Picks the module that reads a source's log, by `Settings.kind`. Everything in cdc/ reaches the source only through it.

Adding a kind means one module and one line in LOGS. Each module provides these. `conn` is what its connect() gives, `p` the
state.Pipeline, and positions are whole numbers that only go up:

    SAVES_LOG                                  whether the log is saved on this computer until it is applied, because the source
                                               deletes it by age. Then Pipeline.log_limit says how much disk that may take
    LOGS_ALL_CHANGES                           whether every changed row is in the log. If not, messages can be changes.OutOfDate
    SHOWS_ALL_TABLES                           whether visible_tables() also has the tables on which this user has no right at all
    CAN_HIDE_CHANGES                           whether a session can keep its changes out of the log. Then Pipeline.watch_sessions_s says
                                               how often to look for one
    TEXTS                                      a changes.LogTexts, for the interface
    CONNECTION_ERRORS                          exceptions that mean the source can't be reached now: a schedule tries again
    READY_MADE_PUBLICATION                     whether init can use a publication that an administrator made
    connect(settings, silence_s=None)          context: a connection to the source. It counts as lost if the source says nothing for silence_s seconds
                                               when it should, at least while connecting
    check(conn, schema, tables, publication)   everything replication needs, as [Check]. Reads only. `publication`: a ready-made one, or ""
    connection_failed(settings, error)         how far connecting got, as [Check], after one of CONNECTION_ERRORS or changes.LoginRefused
    setup_sql(conn, schema, tables, publication)         ([what an administrator can run to add what is missing], the publication to use
                                               then, or ""). Reads only
    describe_table(conn, schema, table)        the Table. Reads only
    visible_tables(conn, schema)               {table: may this user read it?}, as far as the source tells. Reads only
    schemas(conn)                              [those with tables that this user can see], without the source's own. Reads only
    plan(conn, schema, p, name, others)        write in `p` what prepare() will create and change. `others` are the plans of the
                                               connection's other replications. Changes nothing, so `p` can be saved first
    prepare(conn, schema, p)                   create and change it
    undo(settings, conn, p)                    take back what prepare() and first_snapshot() did, also if they were cut short
                                               or never began because plan() failed
    undo_sql(settings, p)                      [what an administrator can run after undo() to remove what pg2lake didn't make]
    first_snapshot(settings, conn, p)          context: (position, the source's clock, DuckDB connection). The last one shows the
                                               source, attached as `src`, exactly at that position, in a transaction that is
                                               already open
    new_snapshot(settings, conn, p, tables)    the same for some tables later, to copy them again. The log is being saved meanwhile
    unlogged(settings, conn, p)                (what can change rows without being logged, as a list to save in Pipeline.cascades; {table:
                                               why it may be out of date already, because something in that list is new})
    current_position(conn)                     (position, the source's clock in seconds since 1970): all before it can be read
    collecting(settings, p, wait_s=2)          context: meanwhile the log is saved here, if this source needs that. Gives what does it,
                                               with `alive`, `error` and stop(), or None if another process does it or it isn't
                                               needed. `wait_s`: how long to wait for another process to end
    check_log(settings, conn, p)               LogBroken if changes were lost, ReadElsewhere if something else has read them. Fills in
                                               what the plan of an older version lacks; a run saves `p` afterwards
    check_restart(settings, conn, p)           the same after a time in which nothing ran here, before anything is started
    check_table(conn, schema, p, table)        LogBroken if changes to this table can no longer be matched
    readable(settings, p, until, deadline=None)          wait until the log can be read up to `until`, or a part of it: up to where. Waits
                                               until `deadline` (time.monotonic()) at most. LogBroken,
                                               or LogWaits if there is nothing to read yet
    read_round(settings, conn, p, until, limit=None)     (position, message, original bytes) of the next whole transactions, up to `until`.
                                               Messages are those of changes.py. Reading again gives the same ones.
                                               ReadElsewhere, at the end, if they may not be all that follow p.position
    confirm(settings, conn, p, position)       everything before `position` is stored in the copies: the source may delete it.
                                               `p` is saved with that position first, so the source is never ahead of it
    status(settings, conn, p)                  the LogStatus
    behind(conn, p, now)                       bytes of log between p.position and position `now`
    warnings(settings)                         {kind of trouble: what the user should know and do about it}
    present_moment(settings, table, left)      context: the changes.Present of now, for `verify`. left() gives the seconds that remain.
                                               May raise TooSlow
    adopt(con, snapshot)                       begin a transaction on a DuckDB connection that shows this snapshot of `src`. Only where
                                               Present has a snapshot
    converter(type_name, type_id)              how a value from the log becomes the text the copy expects; None: as it is
    decode(raw, description, operation)        the message in the original bytes of a change, to show it again later. `description`: the
                                               original bytes of the table's Relation before it. None if they aren't enough
    column_names(description)                  the names of the columns decode() gives values for; [] if they aren't known
    position_text(position), position_number(text)      a position the way the source writes it, and back
"""

import importlib

# Kind -> its log module. Imported when it is needed: MySQL's uses optional packages.
LOGS = {"postgres": "postgres.log", "mysql": "mysql.log"}


def of(settings):
    """The log module for these settings."""
    return get(settings.kind)


def get(kind: str):
    """The log module for a kind, or an error that names the ones that exist."""
    if kind not in LOGS:
        raise ValueError(f"No log reader for {kind!r}, only for {', '.join(LOGS)}")
    try:
        return importlib.import_module(f".{LOGS[kind]}", __package__)
    except ModuleNotFoundError as error:
        if (error.name or "").startswith("pg2lake"):
            raise
        raise ImportError(f"Replication from this kind of database needs the package {error.name}: pip install 'pg2lake[{kind}]'") from None
