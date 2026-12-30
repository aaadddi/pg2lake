"""Turns the saved binlog (spool.py) into the messages that every source gives (../changes.py)."""

from pathlib import Path

from pymysqlreplication.constants import FIELD_TYPE

from ..changes import Begin, Commit, Delete, Insert, LogBroken, OutOfDate, Relation, Truncate, Update
from . import binlog, cascades, row_values, spool, statements

ROUND_CHANGES = 100_000                      # a round ends after the transaction that reaches this
_LOW = (1 << 32) - 1

# How each type is written in the binlog
_NUMBER_OF = {
    "tinyint": {FIELD_TYPE.TINY}, "smallint": {FIELD_TYPE.SHORT}, "mediumint": {FIELD_TYPE.INT24}, "int": {FIELD_TYPE.LONG},
    "bigint": {FIELD_TYPE.LONGLONG}, "float": {FIELD_TYPE.FLOAT}, "double": {FIELD_TYPE.DOUBLE}, "bit": {FIELD_TYPE.BIT},
    "decimal": {FIELD_TYPE.NEWDECIMAL}, "year": {FIELD_TYPE.YEAR}, "date": {FIELD_TYPE.DATE, FIELD_TYPE.NEWDATE},
    "datetime": {FIELD_TYPE.DATETIME2}, "timestamp": {FIELD_TYPE.TIMESTAMP2}, "time": {FIELD_TYPE.TIME2},
    "json": {FIELD_TYPE.JSON}, "enum": {FIELD_TYPE.ENUM}, "set": {FIELD_TYPE.SET},
    **dict.fromkeys(["char", "binary"], {FIELD_TYPE.STRING}),
    **dict.fromkeys(["varchar", "varbinary"], {FIELD_TYPE.VARCHAR, FIELD_TYPE.VAR_STRING}),
}


def read(folder: Path, schema: str, p, until: int, limit: int | None = None):
    """(position, message, original bytes) of the transactions after `p.position`, up to `until`. Ends after the transaction in
    which `limit` changes are reached. LogBroken for what can't be repeated in a copy. The bytes of a changed row are the row only,
    without the event it came in. Those of a Relation are what is needed to read them (row_values.describe)."""
    ids = {table: n for n, table in enumerate(p.tables)}
    said, count, description, decoder, finder = set(), 0, None, None, cascades.Finder(p.cascades)
    for head, end, events in spool.transactions(folder, p.position, until):
        if end.commit == end.end:                    # nothing about our tables up to here
            continue
        if head.description != description:
            description, decoder = head.description, row_values.Decoder(bytes.fromhex(head.description))
        held = None                                  # of an XA transaction: only its end says whether it counts
        place, begun, warned = end.previous, False, set()
        for raw in events:
            event = binlog.Event(raw)
            place = _place(place, event)
            if not begun:
                begun = True
                yield end.commit, Begin(end.commit, binlog.commit_time_us(event) or end.time * 1_000_000), b""
            if event.kind == binlog.XA_PREPARE:
                if not binlog.one_phase(event):
                    raise LogBroken("A distributed transaction (XA) changed a replicated table, or one that a foreign key leads from to a "
                                    "replicated table. pg2lake can't follow that yet")
                released, held = held or (), None
            elif event.kind == binlog.QUERY:
                sql = binlog.statement(event).decode("utf-8", "replace")
                if sql.startswith("XA START"):
                    held = []
                found = _of_statement(sql, binlog.database(event), binlog.sql_mode(event), schema, p, ids)
            elif event.kind in binlog.ROWS or event.kind == binlog.TABLE_MAP:
                found = _of_rows(decoder.event(raw), raw, bytes.fromhex(description), p, ids, finder)
            elif event.kind == binlog.NOTE:
                found = _out_of_date(cascades.read_note(raw), schema, ids, finder)
            else:
                continue
            if event.kind != binlog.XA_PREPARE:
                released = ((place, message, original) for message, original in found)
            if held is not None:
                held += released
                continue
            for at, message, original in released:
                if isinstance(message, (OutOfDate, Relation)):         # once is enough: in a transaction, and in a round
                    seen, what = ((said, (message, original and row_values.columns_in(original))) if isinstance(message, Relation)
                                  else (warned, message))
                    if what in seen:
                        continue
                    seen.add(what)
                else:
                    count += 1
                yield at, message, original
        yield end.end, Commit(end.end), b""
        if count >= (ROUND_CHANGES if limit is None else limit):
            return


def _place(before: int, event: binlog.Event) -> int:
    """Where an event starts. It only has the last 32 bits of where it ends."""
    ends = before & ~_LOW | event.end
    return (ends if ends >= before else ends + _LOW + 1) - event.size


def _of_rows(event, raw: bytes, file_start: bytes, p, ids: dict[str, int], finder: cascades.Finder):
    """The changes in an event with rows, or the description of a table before them. Then what they may have changed elsewhere.
    `file_start` is the event at the start of the binlog file."""
    if event.table not in ids:
        return
    n = ids[event.table]
    if raw[4] == binlog.TABLE_MAP:
        yield Relation(n, event.schema, event.table, _columns(event, p)), row_values.describe(file_start, raw)
        return
    parent, names, hits = (event.schema, event.table), [c.name for c in event.columns], set()
    needs_rows = finder.needs_rows(parent, raw)
    for old, new, original in row_values.rows_with_bytes(event):
        yield (Insert(n, new) if old is None else Delete(n, old) if new is None else Update(n, old, new)), original
        if needs_rows:
            hits.add(finder.find(parent, raw, names, [(old, new)]))
    if not needs_rows:
        hits.add(finder.find(parent, raw))
    for hit in hits - {None}:
        yield from _out_of_date((parent, *hit), event.schema, ids, finder)


def _out_of_date(change: tuple, schema: str, ids: dict[str, int], finder: cascades.Finder):
    """The replicated tables that MySQL may have changed because of this one, without logging it."""
    parent, action, columns = change
    tables = tuple(sorted(name for db, name in finder.reached(parent, action, columns) if db == schema and name in ids))
    if tables:
        yield OutOfDate(tables, cascades.why(cascades.name_of(parent, schema), action)), b""


def _columns(event, p) -> tuple:
    """The columns in the log, as state.Pipeline has them. One with another type than the copy was made with gets a type number
    that no column has, so it counts as changed."""
    known = {name: ((name, number, modifier), kind) for (name, number, modifier), kind in zip(p.columns[event.table],
                                                                                              p.types[event.table])}
    out = []
    for column in event.columns if hasattr(event, "columns") else event.get_table().columns:
        if column.name is None:
            raise LogBroken("MySQL's log has no column names any more (binlog_row_metadata must be FULL), so changes were lost")
        expected, kind = known.get(column.name, (None, None))
        same = expected and column.type in _NUMBER_OF.get(kind, {FIELD_TYPE.BLOB})
        out.append(expected if same else (column.name, -1, 0))
    return tuple(out)


def _of_statement(sql: str, database: str, mode: int | None, schema: str, p, ids: dict[str, int]):
    """What a statement does, if it is about our tables."""
    first = " ".join(sql.split(None, 2)[:2]).upper()
    if first.startswith("ROLLBACK TO"):
        raise LogBroken("Part of a transaction was undone (ROLLBACK TO SAVEPOINT) after it also changed a table that isn't InnoDB. "
                        "MySQL's log still has the undone changes, so they can't be told apart")
    if first in ("XA COMMIT", "XA ROLLBACK"):        # its XA PREPARE has stopped us, if it was about our tables
        return
    if (found := statements.effect(sql, database, schema, set(ids), mode, p.any_case)) is None:
        return
    what, tables = found
    if what == statements.STOP:
        raise LogBroken(f"{', '.join(tables)}: the table was changed with {first}, and pg2lake can't repeat that in the copy yet")
    for table in tables:
        yield Relation(ids[table], schema, table, tuple(tuple(c) for c in p.columns[table])), b""
    yield Truncate(tuple(ids[t] for t in tables)), sql.encode()
