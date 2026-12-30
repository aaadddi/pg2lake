"""Folds changes, in commit order, into what has to change in the copy, and lists every change.

A table with a primary key is folded into the final state of each key. A table without one is folded into how
many copies of each complete row were added or removed: identical rows can't be told apart, but don't need to be.

The folded state is what gets written to the copy. The list is what the change log keeps.
Pure: no database and no files, so the ordering rules can be tested with hand-written messages.
"""

from dataclasses import dataclass, field

from ..sources.changes import UNCHANGED, Begin, Commit, Delete, Insert, OutOfDate, Relation, Truncate, Update


class SchemaChanged(Exception):
    """The table no longer has the columns its copy was made with."""


@dataclass
class Row:
    """The latest version of a row.

    values   text from the log. Values still UNCHANGED must be read from the copy
    origin   the key this row had in the copy, set only while some values are UNCHANGED
    change   index in TableBatch.log of the change that made this version
    """
    values: list
    origin: tuple | None = None
    change: int | None = None


@dataclass(frozen=True)
class LogEntry:
    """Where one change is in the source's log.

    lsn             position of the change itself
    commit_lsn      position of its transaction's commit
    commit_time_us  when the source committed it, in microseconds since 1970
    number          its place inside the transaction, from 1
    raw             the original message, byte for byte
    description     the original message that describes the table's columns, if the source needs that to read `raw` again
    """
    lsn: int
    commit_lsn: int
    commit_time_us: int
    transaction_id: int
    number: int
    raw: bytes
    description: bytes = b""


@dataclass(frozen=True)
class LoggedChange:
    """One insert, update, delete or truncate.

    key             the row's key after the change (before it, for a delete); None for a truncate
    old_key         the previous key, only if the change moved the row to another key
    before_change   index of the earlier change in this batch that made the previous version, or
    before_key      the key to find the previous version by in the copy. Neither: there was none
    before_sent     the previous version as Postgres sent it, for a table without a primary key
    after           the new version; None for a delete or truncate

    A table without a primary key has none of the key fields.
    """
    operation: str
    entry: LogEntry
    key: tuple | None = None
    old_key: tuple | None = None
    before_change: int | None = None
    before_key: tuple | None = None
    before_sent: list | None = None
    after: Row | None = None


@dataclass
class TableBatch:
    """One table's changes.

    rows        key -> its final Row, or None if it was deleted. Every key here replaces that key in the copy
    row_counts  for a table without a primary key, instead of `rows`: complete row -> copies added (removed if negative)
    truncated   the whole copy is emptied first
    log         every change, in commit order
    """
    rows: dict[tuple, Row | None] = field(default_factory=dict)
    row_counts: dict[tuple, int] = field(default_factory=dict)
    truncated: bool = False
    log: list[LoggedChange] = field(default_factory=list)

    @property
    def changes(self) -> int:
        """How many changes the batch holds."""
        return len(self.log)

    def count(self, operation: str) -> int:
        """How many changes of one kind the batch holds."""
        return sum(change.operation == operation for change in self.log)


class Batch:
    """Collects decoded messages into one TableBatch per table.

    columns   table -> [(name, type oid, type modifier)] the copy was made with
    keys      table -> positions of the primary key columns; empty if whole rows are compared instead
    applied   table -> log position its copy already holds
    """

    def __init__(self, schema: str, columns: dict[str, list], keys: dict[str, list[int]], applied: dict[str, int]):
        """`applied` holds the position each table already has: earlier changes are skipped."""
        self.schema, self.columns, self.keys, self.applied = schema, columns, keys, applied
        self.tables: dict[str, TableBatch] = {}
        self.out_of_date: dict[str, tuple[str, float]] = {}      # table -> (why, since) if rows changed that aren't in the log
        self.end_lsn: int | None = None        # end of the last whole transaction
        self.transactions = 0
        self._relations: dict[int, str] = {}
        self._descriptions: dict[int, bytes] = {}                # relation -> the original bytes of its description
        self._unusable: dict[str, str] = {}    # table -> why its changes can't be applied, as it is defined now
        self._transaction = Begin(0)
        self._number = 0                       # changes seen in the current transaction

    def add(self, msg, lsn: int = 0, raw: bytes = b"") -> None:
        """Take in the next decoded message; `lsn` and `raw` are its position and original bytes."""
        if isinstance(msg, Begin):
            self._transaction, self._number = msg, 0
        elif isinstance(msg, Commit):
            self.end_lsn = msg.end_lsn
            self.transactions += 1
        elif isinstance(msg, Relation):
            self._relation(msg)
            self._descriptions[msg.id] = raw or self._descriptions.get(msg.id, b"")
        elif isinstance(msg, OutOfDate):
            for table in msg.tables:
                if self._transaction.commit_lsn >= self.applied[table]:
                    self.out_of_date.setdefault(table, (msg.why, self._transaction.commit_time_us / 1e6))
        elif isinstance(msg, Truncate):
            entry = self._next_entry(lsn, raw)
            for relation in msg.relations:
                if table := self._table(relation):
                    _truncate(table, entry)
        elif isinstance(msg, (Insert, Update, Delete)):
            entry = self._next_entry(lsn, raw, self._descriptions.get(msg.relation, b""))
            if table := self._table(msg.relation):
                name = self._relations[msg.relation]
                key_at = self.keys[name]
                if key_at:
                    _check_key(name, key_at, msg)
                    _APPLY[type(msg)](table, key_at, msg, entry)
                else:
                    _apply_whole_row(table, msg, entry)

    def _next_entry(self, lsn: int, raw: bytes, description: bytes = b"") -> LogEntry:
        """The log details of the next change in the current transaction."""
        self._number += 1
        t = self._transaction
        return LogEntry(lsn, t.commit_lsn, t.commit_time_us, t.transaction_id, self._number, raw, description)

    def _relation(self, msg: Relation) -> None:
        """Remember a table's id, and stop if its columns are no longer the ones the copy has."""
        want = self.columns.get(msg.table) if msg.schema == self.schema else None
        if want is None:
            raise SchemaChanged(f"{msg.schema}.{msg.table} is not one of the replicated tables: was a table renamed?")
        self._relations[msg.id] = msg.table
        self._unusable.pop(msg.table, None)
        if list(msg.columns) != [tuple(c) for c in want]:
            self._unusable[msg.table] = f"The columns of {msg.table} changed: " + describe_change(want, msg.columns)
        elif why := _wrong_identity(msg, self.keys[msg.table]):
            self._unusable[msg.table] = why
        self._stop_if_unusable(msg.table)

    def _stop_if_unusable(self, table: str) -> None:
        """Stop if the table's definition doesn't fit the copy, unless the copy already holds this transaction."""
        if table in self._unusable and self._transaction.commit_lsn >= self.applied[table]:
            raise SchemaChanged(self._unusable[table])

    def _table(self, relation: int) -> TableBatch | None:
        """The table's batch, or None if its copy already holds this transaction (after a crash)."""
        name = self._relations[relation]
        if self._transaction.commit_lsn < self.applied[name]:
            return None
        self._stop_if_unusable(name)
        return self.tables.setdefault(name, TableBatch())


def _wrong_identity(msg: Relation, key_at: list[int]) -> str:
    """Why old rows arrive without what the copy is matched by: its key or, without one, the complete row. "" if they don't."""
    if msg.identity is None or (key_at and list(msg.identity) == list(key_at)):
        return ""
    def named(at) -> str:
        """The names of the columns at these positions."""
        return ", ".join(msg.columns[i][0] for i in at)
    return (f"The source identifies the rows of {msg.table} by {named(msg.identity) or 'no column'}, not by "
            f"{named(key_at) or 'complete rows'}: its primary key or REPLICA IDENTITY was changed")


def _check_key(table: str, key_at: list[int], msg: Insert | Update | Delete) -> None:
    """A row without its key would match nothing in the copy, and the change would be lost without an error."""
    for row in (getattr(msg, "old", None), getattr(msg, "new", None)):
        if row is not None and any(row[i] is None for i in key_at):
            raise SchemaChanged(f"A changed row of {table} arrived without its primary key")


def _key_of(values: list, key_at: list[int]) -> tuple:
    """The primary key values of a row."""
    return tuple(values[i] for i in key_at)


def _previous_version(table: TableBatch, key: tuple) -> dict:
    """Where the version of a row before the next change is, as LoggedChange fields."""
    if key in table.rows:
        row = table.rows[key]
        return {"before_change": row.change if row else None}
    if table.truncated:
        return {}
    return {"before_key": key}


def _truncate(table: TableBatch, entry: LogEntry) -> None:
    """Every row is gone, including those changed earlier in this batch."""
    table.rows, table.row_counts, table.truncated = {}, {}, True
    table.log.append(LoggedChange("truncate", entry))


def _insert(table: TableBatch, key_at: list[int], msg: Insert, entry: LogEntry) -> None:
    """A new row."""
    key = _key_of(msg.new, key_at)
    row = Row(msg.new, change=len(table.log))
    table.log.append(LoggedChange("insert", entry, key, after=row))
    table.rows[key] = row


def _delete(table: TableBatch, key_at: list[int], msg: Delete, entry: LogEntry) -> None:
    """A row is gone. Postgres sends only its key."""
    key = _key_of(msg.old, key_at)
    table.log.append(LoggedChange("delete", entry, key, **_previous_version(table, key)))
    table.rows[key] = None


def _update(table: TableBatch, key_at: list[int], msg: Update, entry: LogEntry) -> None:
    """A new version of a row, possibly under another key and without its large unchanged values."""
    new = list(msg.new)
    if msg.old is not None:                    # an unchanged large key column is in the old row
        for i in key_at:
            if new[i] is UNCHANGED:
                new[i] = msg.old[i]
    old_key = _key_of(msg.old, key_at) if msg.old is not None else _key_of(new, key_at)
    new_key = _key_of(new, key_at)

    previous = table.rows.get(old_key)
    origin = None
    if UNCHANGED in new:
        origin = previous.origin if previous else old_key
        if previous:                           # take them from the version earlier in this batch
            new = [p if v is UNCHANGED else v for v, p in zip(new, previous.values)]
    row = Row(new, origin if UNCHANGED in new else None, change=len(table.log))

    moved = old_key != new_key
    table.log.append(LoggedChange("update", entry, new_key, old_key if moved else None,
                                  **_previous_version(table, old_key), after=row))
    if moved:
        table.rows[old_key] = None
    table.rows[new_key] = row


def _apply_whole_row(table: TableBatch, msg: Insert | Update | Delete, entry: LogEntry) -> None:
    """A change to a table without a primary key. Postgres sends the complete old row (REPLICA IDENTITY FULL)."""
    old = None if isinstance(msg, Insert) else msg.old
    new = None if isinstance(msg, Delete) else list(msg.new)
    if old is None and not isinstance(msg, Insert):
        raise SchemaChanged("Postgres no longer sends complete old rows for a table without a primary key: its "
                            "REPLICA IDENTITY was changed")
    if new is not None and old is not None:    # large values that didn't change are only in the old row
        new = [before if value is UNCHANGED else value for value, before in zip(new, old)]
    for row, copies in ((old, -1), (new, 1)):
        if row is not None:
            table.row_counts[tuple(row)] = table.row_counts.get(tuple(row), 0) + copies
    operation = {Insert: "insert", Update: "update", Delete: "delete"}[type(msg)]
    after = Row(new, change=len(table.log)) if new is not None else None
    table.log.append(LoggedChange(operation, entry, before_sent=old, after=after))


_APPLY = {Insert: _insert, Update: _update, Delete: _delete}


def describe_change(old, new) -> str:
    """"added x; removed y; type changed: z" between two [(name, oid, modifier)] lists."""
    before, after = {c[0]: tuple(c[1:]) for c in old}, {c[0]: tuple(c[1:]) for c in new}
    parts = [
        ("added", [c for c in after if c not in before]),
        ("removed", [c for c in before if c not in after]),
        ("type changed:", [c for c in before if c in after and before[c] != after[c]]),
    ]
    return "; ".join(f"{what} {', '.join(names)}" for what, names in parts if names) or "different order"
