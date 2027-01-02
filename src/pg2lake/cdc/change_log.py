"""The change log: every captured change, with the values before and after and the original log message.

Stored as Parquet files in warehouse/cdc-log/<table>/, one per table and round of changes. A file counts
only once history.py lists it, which happens after the table itself is committed. So the log never
shows a change the copy doesn't have.
"""

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow as pa

from ..connection.config import DEFAULT_KIND, Settings
from ..connection.duck import connect as connect_duckdb
from ..copies.export import _quote
from ..sources import logs
from ..sources.changes import Delete, Insert, Truncate, Update
from ..storage import disk_space
from . import history
from .batch import LoggedChange, TableBatch
from .history import ChangeFile
from .values import display_sql, text_array, to_copy_text, typed_sql, unchanged_array

OPERATIONS = ("insert", "update", "delete", "truncate")
SMALL_FILE_BYTES = 32 << 20      # smaller files are merged...
MERGE_AT = 50                    # ...once a table has this many
FILES_PER_READ = 32

FIELDS = ("snapshot_id, operation, key, old_key, before, after, epoch_us(committed_at), commit_lsn, lsn, "
          "transaction_id, number, raw_message, description")
# The files' rows. Those written before the descriptions were saved have no column for them.
FILES = "(SELECT NULL::BLOB AS description WHERE false UNION ALL BY NAME SELECT * FROM read_parquet(?, union_by_name = true))"


@dataclass(frozen=True)
class Change:
    """One change as shown to a user. `before` and `after` are {column: exact text or None}. `description` are the source's original
    bytes that describe the table, None if they weren't saved."""
    table: str
    snapshot_id: int
    operation: str
    key: dict | None
    old_key: dict | None
    before: dict | None
    after: dict | None
    committed_at: datetime
    commit_lsn: int
    lsn: int
    transaction_id: int
    number: int
    raw_message: bytes
    description: bytes | None = None

    @property
    def changed_columns(self) -> list[str]:
        """Columns an update gave another value."""
        if self.before is None or self.after is None:
            return []
        return [c for c, value in self.after.items() if self.before.get(c) != value]


@dataclass(frozen=True)
class TableLayout:
    """What is needed to interpret a table's log values.

    names      column names
    sql_types  DuckDB type of each column
    convert    per column, the function that prepares its log text (None: use it as it is)
    key_at     positions of the primary key columns; empty if the table has none
    """
    names: list[str]
    sql_types: list[str]
    convert: list
    key_at: list[int]


# ---------------------------------------------------------------- files

def folder(settings: Settings, table: str) -> Path:
    """Where a table's change-log files are."""
    return settings.warehouse / "cdc-log" / table


def file_path(settings: Settings, table: str, snapshot_id: int, end_position: int) -> Path:
    """The file for one round. Its name says which snapshot and log position it belongs to."""
    return folder(settings, table) / f"{snapshot_id}-{end_position}.parquet"


def describe_file(table: str, path: Path, end_position: int) -> tuple[ChangeFile, dict[str, int]]:
    """The list entry for a file and its number of changes per operation, read from the file itself."""
    with connect_duckdb() as con:
        rows = con.execute(
            "SELECT operation, count(*), min(snapshot_id), max(snapshot_id), max(epoch_us(committed_at)) "
            "FROM read_parquet(?) GROUP BY operation", [str(path)]).fetchall()
    operations, counts, first, last, newest = zip(*rows)
    file = ChangeFile(str(path), table, min(first), max(last), end_position, sum(counts), path.stat().st_size, max(newest))
    return file, dict(zip(operations, counts))


# ---------------------------------------------------------------- writing

def write(con: duckdb.DuckDBPyConnection, path: Path, snapshot_id: int, batch: TableBatch, layout: TableLayout,
          copy_rows_sql: str | None) -> None:
    """Write a table's changes to `path`, before the changes themselves are committed.

    `copy_rows_sql` reads the current copy (at least the files holding the changed keys). It supplies the
    values Postgres doesn't send: the previous version of a row, and large values that didn't change.
    """
    con.register("log_input", _input_table(batch.log, layout))
    _create_copy_rows(con, layout, copy_rows_sql)
    _create_after_versions(con, layout)

    columns = range(len(layout.names))
    earlier_version = _json_sql(layout, [f"p.v{i}" for i in columns])
    copied_version = _json_sql(layout, [display_sql(f"c.v{i}", layout.sql_types[i]) for i in columns])
    new_version = _json_sql(layout, [f"a.v{i}" for i in columns])
    key_columns = range(len(layout.key_at))
    find_before = " AND ".join(f"c.v{layout.key_at[n]} = {_typed_key(f'l.b{n}', layout, n)}"
                               for n in key_columns) or "false"
    sent_version = "NULL" if layout.key_at else _json_sql(
        layout, [_sent_sql(f"l.d{i}", sql_type) for i, sql_type in enumerate(layout.sql_types)])
    path.parent.mkdir(parents=True, exist_ok=True)
    destination = str(path).replace("'", "''")
    con.execute(f"""
        COPY (
            SELECT {int(snapshot_id)}::BIGINT AS snapshot_id, l.operation, l.key, l.old_key,
                   CASE WHEN l.before_change IS NOT NULL THEN {earlier_version}
                        WHEN l.has_before_sent THEN {sent_version}
                        WHEN c.found THEN {copied_version} END AS before,
                   CASE WHEN a.position IS NOT NULL THEN {new_version} END AS after,
                   make_timestamptz(l.commit_time_us) AS committed_at,
                   l.commit_lsn, l.lsn, l.transaction_id, l.number, l.raw_message, l.description
            FROM log_input l
            LEFT JOIN after_versions a ON a.position = l.position
            LEFT JOIN after_versions p ON p.position = l.before_change
            LEFT JOIN copy_rows c ON {find_before}
            ORDER BY l.position
        ) TO '{destination}' (FORMAT parquet, COMPRESSION zstd)""")


def _input_table(log: list[LoggedChange], layout: TableLayout) -> pa.Table:
    """The changes as an Arrow table.

    c<i>, m<i>   value of column i in the new version, and whether Postgres left it out
    o<n>         key to find left-out values by in the copy
    b<n>         key to find the previous version by in the copy
    d<i>         column i of the previous version as Postgres sent it (only without a primary key)
    """
    entries = [change.entry for change in log]
    data = {
        "position": pa.array(range(len(log)), pa.int64()),
        "operation": pa.array([change.operation for change in log], pa.string()),
        "key": pa.array([_key_json(change.key, layout) for change in log], pa.string()),
        "old_key": pa.array([_key_json(change.old_key, layout) for change in log], pa.string()),
        "before_change": pa.array([change.before_change for change in log], pa.int64()),
        "commit_time_us": pa.array([e.commit_time_us for e in entries], pa.int64()),
        "commit_lsn": pa.array([e.commit_lsn for e in entries], pa.int64()),
        "lsn": pa.array([e.lsn for e in entries], pa.int64()),
        "transaction_id": pa.array([e.transaction_id for e in entries], pa.int64()),
        "number": pa.array([e.number for e in entries], pa.int64()),
        "raw_message": pa.array([e.raw for e in entries], pa.binary()),
        "description": pa.array([e.description or None for e in entries], pa.binary()),       # the same in every row: takes no space
        "has_before_sent": pa.array([change.before_sent is not None for change in log], pa.bool_()),
        "has_after": pa.array([change.after is not None for change in log], pa.bool_()),
    }
    for i, convert in enumerate(layout.convert):
        values = [to_copy_text(change.after.values[i], convert) if change.after else None for change in log]
        data[f"c{i}"] = text_array(values)
        data[f"m{i}"] = unchanged_array(values)
        if not layout.key_at:
            data[f"d{i}"] = text_array([to_copy_text(change.before_sent[i], convert) if change.before_sent else None
                                        for change in log])
    origins = [change.after.origin if change.after else None for change in log]
    before_keys = [change.before_key for change in log]
    for n, i in enumerate(layout.key_at):
        for prefix, keys in (("o", origins), ("b", before_keys)):
            data[f"{prefix}{n}"] = text_array([to_copy_text(k[n], layout.convert[i]) if k else None for k in keys])
    return pa.table(data)


def _key_json(key: tuple | None, layout: TableLayout) -> str | None:
    """A primary key as JSON text: {"id": "42"}."""
    if key is None:
        return None
    named = {layout.names[i]: to_copy_text(value, layout.convert[i]) for value, i in zip(key, layout.key_at)}
    return json.dumps(named, ensure_ascii=False)


def _typed_key(expression: str, layout: TableLayout, n: int) -> str:
    """SQL for the n-th key column, from log text."""
    return typed_sql(expression, layout.sql_types[layout.key_at[n]])


def _create_copy_rows(con, layout: TableLayout, copy_rows_sql: str | None) -> None:
    """Table copy_rows: the rows of the current copy that the log refers to, columns named v0, v1, ..."""
    if copy_rows_sql is None:
        columns = ", ".join(f"CAST(NULL AS {t}) AS v{i}" for i, t in enumerate(layout.sql_types))
        con.execute(f"CREATE TABLE copy_rows AS SELECT {columns}, true AS found LIMIT 0")
        return
    keys = range(len(layout.key_at))
    wanted = " UNION ".join(
        "SELECT " + ", ".join(f"{_typed_key(f'{prefix}{n}', layout, n)} AS k{n}" for n in keys)
        + f" FROM log_input WHERE {prefix}0 IS NOT NULL" for prefix in ("o", "b"))
    columns = ", ".join(f"r.{_quote(name)} AS v{i}" for i, name in enumerate(layout.names))
    match = " AND ".join(f"r.{_quote(layout.names[layout.key_at[n]])} = w.k{n}" for n in keys)
    con.execute(f"CREATE TABLE copy_rows AS SELECT {columns}, true AS found "
                f"FROM {copy_rows_sql} r SEMI JOIN ({wanted}) w ON {match}")


def _sent_sql(expression: str, sql_type: str) -> str:
    """SQL for a value Postgres sent, written the way the copy shows it. One the copy can't hold, such as a date
    before year 1 that was corrected later, stays as it was sent: the log must not fail on what really happened."""
    return f"COALESCE(TRY({display_sql(typed_sql(expression, sql_type), sql_type)}), {expression})"


def _create_after_versions(con, layout: TableLayout) -> None:
    """Table after_versions: the complete new version each change made, as exact text, in columns v0, v1, ..."""
    columns = []
    for i, sql_type in enumerate(layout.sql_types):
        columns.append(f"CASE WHEN l.m{i} THEN {display_sql(f'c.v{i}', sql_type)} "
                       f"ELSE {_sent_sql(f'l.c{i}', sql_type)} END AS v{i}")
    match = " AND ".join(f"c.v{layout.key_at[n]} = {_typed_key(f'l.o{n}', layout, n)}"
                         for n in range(len(layout.key_at))) or "false"
    con.execute(f"CREATE TABLE after_versions AS SELECT l.position, {', '.join(columns)} "
                f"FROM log_input l LEFT JOIN copy_rows c ON {match} WHERE l.has_after")


def _json_sql(layout: TableLayout, values: list[str]) -> str:
    """SQL for one row version as JSON text; `values` are the SQL expressions of its columns, as text."""
    pairs = ", ".join("'" + name.replace("'", "''") + f"', {value}" for name, value in zip(layout.names, values))
    return f"CAST(json_object({pairs}) AS VARCHAR)"


# ---------------------------------------------------------------- reading

def read(settings: Settings, table: str, snapshot_id: int | None = None, operations: list[str] | None = None,
         key: str | None = None, limit: int = 200, since: float | None = None, until: float | None = None) -> list[Change]:
    """A table's changes, newest first.

    snapshot_id   only those captured in this snapshot
    operations    only these kinds
    key           only the row with this key value (any key column, before or after the change); without a
                  primary key, rows with this value in any column
    since, until  only those committed from the first time up to the second (seconds since 1970)
    """
    try:
        return _read(settings, table, snapshot_id, operations, key, limit, since, until)
    except duckdb.IOException:       # a run merged the files between listing and opening them
        return _read(settings, table, snapshot_id, operations, key, limit, since, until)


def _read(settings, table, snapshot_id, operations, key, limit, since, until) -> list[Change]:
    """Read files from the newest until there are enough changes."""
    files = [f for f in history.change_files(settings.warehouse, table)
             if snapshot_id is None or f.first_snapshot <= snapshot_id <= f.last_snapshot]
    conditions, values = ["true"], []
    if snapshot_id is not None:
        conditions.append("snapshot_id = ?")
        values.append(snapshot_id)
    if operations:
        conditions.append(f"operation IN ({', '.join('?' * len(operations))})")
        values += operations
    if since is not None:
        conditions.append("epoch_us(committed_at) >= ?")
        values.append(int(since * 1e6))
    if until is not None:
        conditions.append("epoch_us(committed_at) < ?")
        values.append(int(until * 1e6))
    if key:
        has_value = "coalesce(list_contains(json_extract_string({}, '$.*'), ?), false)"
        conditions.append(f"({has_value.format('key')} OR {has_value.format('old_key')} OR (key IS NULL "
                          f"AND ({has_value.format('before')} OR {has_value.format('after')})))")
        values += [key] * 4

    found: list[Change] = []
    with connect_duckdb() as con:
        for start in range(0, len(files), FILES_PER_READ):
            paths = [f.path for f in files[start:start + FILES_PER_READ]]
            rows = con.execute(
                f"SELECT {FIELDS} FROM {FILES} WHERE {' AND '.join(conditions)} "
                "ORDER BY commit_lsn DESC, number DESC LIMIT ?", [paths, *values, limit - len(found)]).fetchall()
            found += [_to_change(table, row) for row in rows]
            if len(found) >= limit:
                break
    return found


def count_by_minute(settings: Settings, since: float | None = None, until: float | None = None) -> list[tuple[str, str, float, int, float]]:
    """(table, operation, minute, number of changes, time of the last one) for every minute with changes, over all
    tables. Times are in seconds since 1970. `since` and `until` limit it, as in read()."""
    try:
        return _count_by_minute(settings, since, until)
    except duckdb.IOException:       # a run merged the files between listing and opening them
        return _count_by_minute(settings, since, until)


def _count_by_minute(settings: Settings, since: float | None, until: float | None) -> list[tuple[str, str, float, int, float]]:
    """Count in the log files themselves: snapshot records can be deleted, the log stays."""
    since_us = int(since * 1e6) if since is not None else 0
    until_us = int(until * 1e6) if until is not None else 2**62
    paths: dict[str, list[str]] = {}
    for file in history.change_files(settings.warehouse):
        if file.newest_commit_us >= since_us:
            paths.setdefault(file.table, []).append(file.path)
    found = []
    with connect_duckdb() as con:
        for table, files in paths.items():
            found += [(table, *row) for row in con.execute(
                "SELECT operation, (epoch_us(committed_at) // 60000000 * 60)::DOUBLE AS minute, count(*), "
                "max(epoch_us(committed_at)) / 1e6 FROM read_parquet(?) WHERE epoch_us(committed_at) >= ? AND epoch_us(committed_at) < ? "
                "GROUP BY ALL ORDER BY minute, operation", [files, since_us, until_us]).fetchall()]
    return found


def _to_change(table: str, row: tuple) -> Change:
    """A row of a change-log file as a Change."""
    snapshot_id, operation, key, old_key, before, after, commit_time_us, *position = row
    versions = [json.loads(v) if v else None for v in (key, old_key, before, after)]
    committed_at = datetime.fromtimestamp(commit_time_us / 1e6, UTC)
    return Change(table, snapshot_id, operation, *versions, committed_at, *position)


def explain_message(change: Change, kind: str = DEFAULT_KIND) -> dict:
    """The original message, decoded again from its stored bytes: {"message", "old", "new"}.

    `kind` is the source's. old and new are what it sent itself, by column. Shown next to `before` and `after`, which
    also use the copy, this lets a reader check one against the other. "message" is "" if what is needed to read it wasn't saved.
    """
    message = logs.get(kind).decode(change.raw_message, change.description or b"", change.operation)
    if message is None:
        return {"message": "", "old": None, "new": None}
    if isinstance(message, Truncate):
        return {"message": "TRUNCATE", "old": None, "new": None}
    # A row that the copy never had has no values of ours to name the columns by
    columns = list(change.after or change.before or logs.get(kind).column_names(change.description or b""))
    sent = {Insert: "INSERT", Update: "UPDATE", Delete: "DELETE"}[type(message)]
    old, new = getattr(message, "old", None), getattr(message, "new", None)
    return {"message": sent, "old": dict(zip(columns, old)) if old else None,
            "new": dict(zip(columns, new)) if new else None}


# ---------------------------------------------------------------- housekeeping

def merge_small_files(settings: Settings, table: str) -> None:
    """Join the newest small files into one, so a short schedule doesn't leave thousands of them. disk_space.NoRoom if that can't be
    done now."""
    small = []
    for file in history.change_files(settings.warehouse, table):
        if file.bytes >= SMALL_FILE_BYTES:
            break
        small.append(file)
    if len(small) < MERGE_AT:
        return
    newest, oldest = small[0], small[-1]
    path = folder(settings, table) / f"merged-{oldest.first_snapshot}-{newest.end_position}.parquet"
    destination = str(path).replace("'", "''")
    disk_space.check({path.parent: sum(f.bytes for f in small)})
    with connect_duckdb() as con:
        con.execute("COPY (SELECT * FROM read_parquet(?, union_by_name = true) ORDER BY commit_lsn, number) "
                    f"TO '{destination}' (FORMAT parquet, COMPRESSION zstd)", [[f.path for f in small]])
    merged, _ = describe_file(table, path, newest.end_position)
    history.replace_change_files(settings.warehouse, small, merged)
    _delete_files(small, keep=str(path))


def delete_before(settings: Settings, committed_before: float) -> None:
    """Delete change-log files whose newest change is older than this time (seconds since 1970)."""
    old = [f for f in history.change_files(settings.warehouse) if f.newest_commit_us < committed_before * 1e6]
    if old:
        history.replace_change_files(settings.warehouse, old, None)
        _delete_files(old)


def _delete_files(files: list[ChangeFile], keep: str = "") -> None:
    """Remove files from disk; one that is already gone is fine."""
    for file in files:
        if file.path != keep:
            Path(file.path).unlink(missing_ok=True)
