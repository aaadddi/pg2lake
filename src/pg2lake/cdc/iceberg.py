"""The Iceberg side of CDC: the first snapshot, and applying a batch of changes in one commit.

PyIceberg can't write delete files, so changes are applied by copy-on-write: files that hold a changed
key are rewritten without those rows, and the new versions are added as a new file. A table without a
primary key works the same way, except that complete rows are compared. The commit also
stores the log position (POSITION), so the data and how far it got can never disagree.
"""

import contextlib
import logging
import shutil
import time
from pathlib import Path

import duckdb
import pyarrow as pa

from .. import sources
from ..connection.config import Settings
from ..connection.duck import connect as connect_duckdb
from ..copies import formats
from ..copies.catalog import is_s3
from ..copies.export import _quote, portable_columns, source_query
from ..copies.lakehouse import CDC_POSITION as POSITION
from ..copies.lakehouse import CDC_SOURCE as SOURCE
from ..copies.lakehouse import drop_table, get_catalog, register_table
from ..copies.lakehouse import versions as versions_now
from ..sources import logs
from ..storage import disk_space, iceberg_files, s3
from . import change_log, versions
from .batch import TableBatch
from .destination import FILLING, in_place, mark, mark_of, s3_staging, staging_folder, table_folder, unmark
from .values import duckdb_type, text_array, to_copy_text, typed_sql, unchanged_array

REPLACED = "pg2lake.cdc.replaced"        # table property: see replace_rows
FILE = "__pg2lake_file"


# ---------------------------------------------------------------- first snapshot

def write_snapshots(settings: Settings, tables: list[str], folder: Path | str, con: duckdb.DuckDBPyConnection,
                    target_bytes: int) -> dict[str, int]:
    """Copy each table, as `con` shows it (see sources/logs.py, first_snapshot), to Parquet files in its
    staging folder. Returns rows per table. Nothing existing is touched yet."""
    rows = {}
    for t in tables:
        disk_space.check({staging_folder(settings, folder, t): 0})
        src = f"src.{_quote(settings.schema)}.{_quote(t)}"
        convert, _ = portable_columns(con, src, dict(sources.columns(settings, t)))
        rows[t] = formats.write(con, source_query(src, None, "month", None, convert), "parquet",
                                staging_folder(settings, folder, t), target_bytes)
    return rows


def upload_snapshots(settings: Settings, tables: list[str], folder: str) -> None:
    """Send the staged snapshots to S3, next to where the tables will be. Nothing existing is touched yet."""
    for t in tables:
        local, there = staging_folder(settings, folder, t), s3_staging(settings, folder, t)
        s3.delete_folder(there)                       # what a killed attempt left
        s3.upload(local, [Path(p).relative_to(local).as_posix() for p in formats.parquet_files(local)], there)
        shutil.rmtree(local)


def create_table(settings: Settings, table: str, folder: Path | str, position: int, target_bytes: int,
                 keep_versions: int, owner: str) -> None:
    """Turn a staged snapshot into the Iceberg table, in `folder`, replacing any table of that name. Its latest
    `keep_versions` metadata files are kept: enough for the retention, so open queries keep working. `owner`: see destination.mark."""
    mark(settings, folder, table, owner)
    drop_table(settings, table)
    location = table_folder(settings, folder, table)
    name = f"snapshot-{int(time.time())}"
    if is_s3(folder):
        staged, data = s3_staging(settings, folder, table), f"{location}/data/{name}"
        files = list(s3.files(staged))
        s3.copy(staged, data, {f: f for f in files})
        register_table(settings, table, in_s3=[f"{data}/{f}" for f in files], location=location)
        s3.delete_folder(staged)
    else:
        data = location / "data" / name
        data.parent.mkdir(parents=True, exist_ok=True)
        staging_folder(settings, folder, table).rename(data)
        try:
            register_table(settings, table, source_dir=data, location=location)
        except BaseException:           # the files would look like someone else's when trying again
            shutil.rmtree(data, ignore_errors=True)
            raise
    tbl = get_catalog(settings).load_table((settings.namespace, table))
    with tbl.transaction() as tx:
        tx.set_properties({
            SOURCE: settings.kind, POSITION: logs.of(settings).position_text(position),
            "write.target-file-size-bytes": str(target_bytes),
            "write.parquet.compression-codec": "zstd",
            "write.metadata.delete-after-commit.enabled": "true",
            "write.metadata.previous-versions-max": str(keep_versions),
        })
    unmark(settings, folder, table, owner)


def target_bytes(settings: Settings, table: str) -> int:
    """The file size the table was made with."""
    tbl = get_catalog(settings).load_table((settings.namespace, table))
    return int(tbl.properties["write.target-file-size-bytes"])


def set_kept_metadata(settings: Settings, table: str, keep_versions: int) -> None:
    """Change how many metadata files the table keeps (see create_table)."""
    tbl = get_catalog(settings).load_table((settings.namespace, table))
    with tbl.transaction() as tx:
        tx.set_properties({"write.metadata.previous-versions-max": str(keep_versions)})


def clear_staging(settings: Settings, tables: list[str], folder: Path | str, unfinished: bool, owner: str = "") -> bool:
    """Delete what a first snapshot left. `unfinished`: it failed or was killed, so there may be files in the tables' own
    folders too. They are only deleted if the folder has the mark of this plan (`owner`): else they are someone else's. The mark stays
    until they are gone. If they can't be deleted, or S3 is away, that is no error, but False is returned: this also runs when
    replication is removed, which must always free the source's log."""
    for t in tables:
        shutil.rmtree(staging_folder(settings, folder, t), ignore_errors=True)
    if not unfinished:
        return True
    clean = True
    for t in tables:
        try:
            if is_s3(folder):
                s3.delete_folder(s3_staging(settings, folder, t))
            found = mark_of(settings, folder, t, owner)
            if found == FILLING and not in_place(settings, folder, t):
                _remove_files(table_folder(settings, folder, t))
            if found is not None:
                unmark(settings, folder, t, owner)
        except (s3.S3Error, OSError) as e:
            logging.getLogger(__name__).warning("unfinished files may be left in %s: %s", folder, s3.explain(e) or e)
            clean = False
            if is_s3(folder):                        # the other tables would only wait for S3 too
                break
    return clean


def _remove_files(location: Path | str) -> None:
    """Delete a table's data/ and metadata/. Anything else in its folder isn't ours."""
    if is_s3(location):
        iceberg_files.remove_table(location)
        return
    for part in ("data", "metadata"):
        if (location / part).exists():
            shutil.rmtree(location / part)


# ---------------------------------------------------------------- applying changes

class Released(ValueError):
    """The table isn't kept up to date any more, such as after a new copy that failed or because something else replaced it."""


def position(settings: Settings, table: str) -> int:
    """The log position a table's copy holds. The interface asks every few seconds, so for a table in S3 the answer is
    kept until the table has another metadata file; those never change."""
    place = dict(versions_now(settings)).get(table, "")
    if place in _positions:
        return _positions[place]
    found = _read_position(settings, table)
    if is_s3(place):
        if len(_positions) > 1000:
            _positions.clear()
        _positions[place] = found
    return found


_positions: dict[str, int] = {}         # metadata file in S3 -> position


def _read_position(settings: Settings, table: str) -> int:
    """The position in a table's metadata."""
    tbl = get_catalog(settings).load_table((settings.namespace, table))
    if POSITION not in tbl.properties:
        raise Released(f"The Iceberg table {table} is no longer the one CDC created")
    return logs.of(settings).position_number(tbl.properties[POSITION])


def _text_table(columns: list[list], prefix: str) -> pa.Table:
    """Text columns as an Arrow table, named <prefix>0, <prefix>1, ..."""
    return pa.table({f"{prefix}{i}": pa.array(c, pa.string()) for i, c in enumerate(columns)})


def apply(settings: Settings, table: str, batch: TableBatch, columns: list, types: list[str], key_at: list[int],
          end_lsn: int, snapshot_id: int, change_file: Path, out_of_date: bool = False) -> dict:
    """Apply one table's batch and record `end_lsn`, in one Iceberg commit. Returns what it did.

    The batch's changes are first written to `change_file`, while the copy still has the old values. `out_of_date`: the copy
    is known to miss changes and will be replaced, so rows that should be in it may be missing."""
    tbl = get_catalog(settings).load_table((settings.namespace, table))
    fields = tbl.schema().fields
    if [f.name for f in fields] != [c[0] for c in columns]:
        raise ValueError(f"The Iceberg table {table} has different columns from the replicated table")
    source = logs.of(settings)
    layout = change_log.TableLayout([f.name for f in fields], [duckdb_type(f.field_type) for f in fields],
                                    [source.converter(t, c[1]) for t, c in zip(types, columns)], key_at)
    files = _data_files(tbl)

    with formats.storable(table, "Iceberg"), connect_duckdb() as con, _new_files(tbl) as added:
        iceberg_files.let_read(con, tbl.location())
        def write_log(hit: list[str], copy_rows_sql: str | None) -> None:
            """Write the change log, if there is room for everything; the SQL reads the rows of the copy that it refers to."""
            _check_room(tbl, batch, [] if batch.truncated else [files[path] for path in hit], change_file)
            change_log.write(con, change_file, snapshot_id, batch, layout, copy_rows_sql)

        if key_at:
            hit, n_rows = _rewrite_by_key(con, tbl, batch, layout, list(files), write_log, added)
        else:
            hit, n_rows = _rewrite_whole_rows(con, tbl, batch, layout, list(files), write_log, out_of_date, added)

    _commit(tbl, [files[path] for path in hit], added, source.position_text(end_lsn))
    return {"changes": batch.changes, "rows_written": n_rows, "keys": len(batch.rows or batch.row_counts),
            "files_rewritten": len(hit), "files_added": len(added),
            "bytes_written": sum(f.file_size_in_bytes for f in added),
            "bytes_read": sum(files[path].file_size_in_bytes for path in hit)}


@contextlib.contextmanager
def _new_files(tbl):
    """A list for data files that are written but not part of the table yet. After an error they are deleted: it is tried again later,
    and each try would leave some more."""
    added = []
    try:
        yield added
    except BaseException:
        for file in added:
            with contextlib.suppress(Exception):      # the first error is the one to show
                tbl.io.delete(file.file_path)
        raise


def _check_room(tbl, batch: TableBatch, rewritten: list, change_file: Path) -> None:
    """disk_space.NoRoom if this batch may not fit. The files that are rewritten stay about as large as they are, and the changes
    themselves take about what the source's log did, in the table and in the change log."""
    changes = sum(len(change.entry.raw or b"") for change in batch.log)
    needed = {change_file.parent: changes}
    if not is_s3(tbl.location()):
        needed[Path(iceberg_files.plain(tbl.location()))] = changes + sum(f.file_size_in_bytes for f in rewritten)
    disk_space.check(needed)


def check_room_to_copy(settings: Settings, tables: list[str], folder: Path | str) -> None:
    """disk_space.NoRoom if these tables may not fit when they are copied again: for a moment there are the staged files and the new
    ones, each about as large as the present copy."""
    needed = {}
    for t in tables:
        size = sum(f.file_size_in_bytes for f in _data_files(get_catalog(settings).load_table((settings.namespace, t))).values())
        needed[staging_folder(settings, folder, t)] = size
        if not is_s3(folder):
            needed[table_folder(settings, folder, t)] = size
    disk_space.check(needed)


def replace_rows(settings: Settings, table: str, folder: Path | str, position: int, mark: str) -> int:
    """Replace all rows by those that write_snapshots() has staged, which are the table at `position`, in one commit. Earlier versions
    stay, as after any other change. The commit also saves `mark`, so that last_replaced() can tell whether it has happened: an empty
    table that stays empty gets no new version. Returns the number of rows."""
    tbl = get_catalog(settings).load_table((settings.namespace, table))
    old = _data_files(tbl)
    names = ", ".join(_quote(f.name) for f in tbl.schema().fields)
    with formats.storable(table, "Iceberg"), connect_duckdb() as con, _new_files(tbl) as added:
        for path in formats.parquet_files(staging_folder(settings, folder, table)):       # one at a time, to bound memory
            added += _write_files(con, tbl, f"SELECT {names} FROM {_files_sql([str(path)])}")
    _commit(tbl, list(old.values()), added, logs.of(settings).position_text(position), {REPLACED: mark})
    return sum(f.record_count for f in added)


def last_replaced(settings: Settings, table: str) -> str:
    """The `mark` of the last replace_rows() that was committed. Empty if there never was one."""
    return get_catalog(settings).load_table((settings.namespace, table)).properties.get(REPLACED, "")


def _data_files(tbl) -> dict:
    """The table's data files by path."""
    tasks = list(tbl.scan().plan_files())
    if any(t.delete_files for t in tasks):
        raise ValueError(f"The Iceberg table {tbl.name()[-1]} has delete files, written by another tool; "
                         f"run `pg2lake doctor {tbl.name()[-1]} --apply` first")
    return {iceberg_files.plain(t.file.file_path): t.file for t in tasks}


def _commit(tbl, removed: list, added: list, position_text: str, properties: dict[str, str] | None = None) -> None:
    """Take data files out of the table and add others, together with the log position and other properties of the table."""
    with tbl.transaction() as tx:
        tx.set_properties({POSITION: position_text, **(properties or {})})
        if removed or added:
            with tx.update_snapshot(snapshot_properties={POSITION: position_text}).overwrite() as snap:
                for f in removed:
                    snap.delete_data_file(f)
                for f in added:
                    snap.append_data_file(f)


def _files_sql(paths: list[str], row_numbers: bool = False) -> str:
    """SQL that reads these data files, with each row's file name and, if asked, its place in the file."""
    listed = ", ".join("'" + p.replace("'", "''") + "'" for p in paths)
    return (f"read_parquet([{listed}], hive_partitioning = false, union_by_name = true, filename = '{FILE}'"
            f"{', file_row_number = true' if row_numbers else ''})")


def _write_files(con, tbl, query: str) -> list:
    """Write a query's rows as new data files of the table, not yet part of it. After an error, none of them are left."""
    from pyiceberg.io.pyarrow import _dataframe_to_data_files

    data = con.sql(query).to_arrow_table()
    if data.num_rows == 0:
        return []
    arrow_schema = tbl.schema().as_arrow()
    data = data.rename_columns(arrow_schema.names).cast(arrow_schema)
    new = iceberg_files.NewFiles(tbl.io)
    try:
        return list(_dataframe_to_data_files(tbl.metadata, data, new))
    except BaseException:
        new.give_up()
        raise


# Both functions below add the data files they write to `added`, and return (data files to take out of the table, rows that are new).

def _rewrite_by_key(con, tbl, batch: TableBatch, layout: change_log.TableLayout, files: list[str], write_log,
                    added: list) -> tuple:
    """Replace every row whose primary key the batch touched by its final version."""
    key_at = layout.key_at
    _load(con, batch, layout.sql_types, layout.convert, key_at)
    names = [_quote(name) for name in layout.names]
    on = " AND ".join(f"b.{names[i]} = k.k{n}" for n, i in enumerate(key_at))
    if batch.truncated:
        hit = files
    elif files:
        hit = [r[0] for r in con.execute(f"SELECT DISTINCT b.{FILE} FROM {_files_sql(files)} b "
                                         f"JOIN keys k ON {on}").fetchall()]
    else:
        hit = []
    write_log(hit, _files_sql(hit) if hit else None)

    n_rows = con.execute("SELECT COUNT(*) FROM new_rows").fetchall()[0][0]
    added += _write_files(con, tbl, _new_rows_sql(con, _files_sql(hit) if hit and not batch.truncated else None, names,
                                                  layout.sql_types, len(key_at), key_at))
    if sum(f.record_count for f in added) != n_rows:
        raise RuntimeError(f"{tbl.name()[-1]}: a large value Postgres left out of the WAL was not found in the copy")
    if not batch.truncated:
        cols = ", ".join(f"b.{n}" for n in names)
        for path in hit:                      # one file at a time, to bound memory
            added += _write_files(con, tbl, f"SELECT {cols} FROM {_files_sql([path])} b ANTI JOIN keys k ON {on}")
    return hit, n_rows


def _rewrite_whole_rows(con, tbl, batch: TableBatch, layout: change_log.TableLayout, files: list[str],
                        write_log, out_of_date: bool, added: list) -> tuple:
    """For a table without a primary key: take out as many copies of each row as were removed, whichever they
    are, because identical rows are interchangeable. Then add the new ones."""
    _load_row_counts(con, batch, layout)
    names = [_quote(name) for name in layout.names]
    columns = range(len(names))
    if batch.truncated:
        hit = files
    else:
        hit = _find_removed_rows(con, tbl, layout, files, out_of_date)
    write_log(hit, None)                      # Postgres sent the complete old rows

    new = ", ".join(f"CAST(r.v{i} AS {layout.sql_types[i]}) AS {names[i]}" for i in columns)
    added += _write_files(con, tbl, f"SELECT {new} FROM row_counts r, UNNEST(range(r.copies)) WHERE r.copies > 0")
    n_rows = sum(f.record_count for f in added)
    if not batch.truncated:
        cols = ", ".join(f"b.{n}" for n in names)
        for path in hit:                      # one file at a time, to bound memory
            added += _write_files(con, tbl, f"SELECT {cols} FROM {_files_sql([path], row_numbers=True)} b "
                                            "ANTI JOIN removed_rows x ON x.path = "
                                            f"b.{FILE} AND x.place = b.file_row_number")
    return hit, n_rows


def _load_row_counts(con, batch: TableBatch, layout: change_log.TableLayout) -> None:
    """DuckDB table row_counts: rows as v0, v1, ... and how many copies to add (or remove, if negative).
    Rows that are different in the log but equal in the copy, such as 0.1 and 0.10 as doubles, are counted together."""
    counts = {row: n for row, n in batch.row_counts.items() if n}
    data = {f"c{i}": text_array([to_copy_text(row[i], convert) for row in counts])
            for i, convert in enumerate(layout.convert)}
    con.register("__row_counts", pa.table({**data, "copies": pa.array(list(counts.values()), pa.int64())}))
    values = ", ".join(f"{_comparable(typed_sql(f'c{i}', sql_type), sql_type)} AS v{i}"
                       for i, sql_type in enumerate(layout.sql_types))
    con.execute(f"CREATE TABLE row_counts AS SELECT {values}, CAST(SUM(copies) AS BIGINT) AS copies "
                "FROM __row_counts GROUP BY ALL HAVING SUM(copies) <> 0")


def _comparable(expression: str, sql_type: str) -> str:
    """SQL for a value to compare whole rows by. Floating-point values are compared as text, because 0.0 and -0.0
    are equal as numbers but are different values."""
    return f"CAST({expression} AS VARCHAR)" if sql_type in ("FLOAT", "DOUBLE") else expression


def _find_removed_rows(con, tbl, layout: change_log.TableLayout, files: list[str], out_of_date: bool) -> list[str]:
    """Choose which rows of the copy to take out: DuckDB table removed_rows (path, place in the file).
    Returns the files they are in. It is an error if the copy doesn't have them all, unless it is known to be out of date."""
    expected = con.execute("SELECT COALESCE(-SUM(copies), 0) FROM row_counts WHERE copies < 0").fetchall()[0][0]
    if not expected:
        return []
    same_row = " AND ".join(
        f"{_comparable(f'b.{_quote(name)}', sql_type)} IS NOT DISTINCT FROM r.v{i}"
        for i, (name, sql_type) in enumerate(zip(layout.names, layout.sql_types)))
    if files:
        con.execute(f"""
            CREATE TABLE removed_rows AS
            SELECT path, place FROM (
                SELECT b.{FILE} AS path, b.file_row_number AS place, r.copies,
                       row_number() OVER (PARTITION BY r.rowid ORDER BY b.{FILE}, b.file_row_number) AS copy_number
                FROM {_files_sql(files, row_numbers=True)} b
                JOIN (SELECT rowid, * FROM row_counts WHERE copies < 0) r ON {same_row})
            WHERE copy_number <= -copies""")
        found = con.execute("SELECT COUNT(*) FROM removed_rows").fetchall()[0][0]
    else:
        con.execute("CREATE TABLE removed_rows (path VARCHAR, place BIGINT)")
        found = 0
    if found != expected and not out_of_date:
        raise RuntimeError(f"{tbl.name()[-1]}: {expected - found:,} rows that Postgres removed or changed are not in the "
                           "copy, so it no longer matches. Run `pg2lake cdc drop`, then `pg2lake cdc init --replace`.")
    return [r[0] for r in con.execute("SELECT DISTINCT path FROM removed_rows ORDER BY path").fetchall()]


def _load(con, batch: TableBatch, sql_types: list[str], convert: list, key_at: list[int]) -> None:
    """Two DuckDB tables: keys (every key the batch touched, typed) and new_rows (final versions as text:
    c<i> value, m<i> true if it must come from the copy, o<n> the key to find it by)."""
    keys = [[to_copy_text(k[n], convert[i]) for k in batch.rows] for n, i in enumerate(key_at)]
    con.register("__keys", _text_table(keys, "k"))
    con.execute("CREATE TABLE keys AS SELECT " + ", ".join(
        f"{typed_sql(f'k{n}', sql_types[i])} AS k{n}" for n, i in enumerate(key_at)) + " FROM __keys")

    rows = [r for r in batch.rows.values() if r is not None]
    data = {}
    for i in range(len(sql_types)):
        values = [to_copy_text(r.values[i], convert[i]) for r in rows]
        data[f"c{i}"] = text_array(values)
        data[f"m{i}"] = unchanged_array(values)
    for n, i in enumerate(key_at):
        data[f"o{n}"] = text_array([to_copy_text(r.origin[n], convert[i]) if r.origin else None for r in rows])
    con.register("new_rows", pa.table(data))


def _new_rows_sql(con, base: str | None, names: list[str], sql_types: list[str], n_keys: int, key_at: list[int]) -> str:
    """The final rows, typed. Values Postgres left out are looked up in the copy; a row whose lookup
    finds nothing is dropped here, which apply() reports as an error."""
    flags = " OR ".join(f"m{i}" for i in range(len(names)))
    missing = con.execute(f"SELECT COUNT(*) FROM new_rows WHERE {flags}").fetchall()[0][0]
    typed = [typed_sql(f"r.c{i}", t) for i, t in enumerate(sql_types)]
    if not missing:
        return "SELECT " + ", ".join(f"{e} AS {n}" for e, n in zip(typed, names)) + " FROM new_rows r"
    if base is None:
        return "SELECT " + ", ".join(names) + " FROM (SELECT " + ", ".join(
            f"{e} AS {n}" for e, n in zip(typed, names)) + f" FROM new_rows r WHERE NOT ({flags}))"
    cols = ", ".join(f"CASE WHEN r.m{i} THEN CAST(b.{n} AS {t}) ELSE {e} END AS {n}"
                     for i, (e, n, t) in enumerate(zip(typed, names, sql_types)))
    on = " AND ".join(f"b.{names[i]} = {typed_sql(f'r.o{n}', sql_types[i])}" for n, i in enumerate(key_at))
    return (f"SELECT {cols} FROM new_rows r LEFT JOIN {base} b ON {on} "
            f"WHERE r.o0 IS NULL OR b.{FILE} IS NOT NULL")


def tidy(settings: Settings, table: str, retention_s: float, leftovers: bool = False) -> int:
    """Expire versions older than the retention and delete files nothing uses. Returns bytes freed. `leftovers`: also look for such
    files if no version is that old, because runs that failed or were killed can leave some."""
    from ..doctor.maintenance import _remove_orphans

    tbl = get_catalog(settings).load_table((settings.namespace, table))
    in_use = versions.protected(tbl)              # the current version, and those of kept snapshots
    cutoff = (time.time() - retention_s) * 1000
    old = [s.snapshot_id for s in tbl.metadata.snapshots
           if s.timestamp_ms <= cutoff and s.snapshot_id not in in_use]
    if leftovers:                                 # before anything is written, which may need the room
        left = _remove_orphans(tbl)[1]
        return left + tidy(settings, table, retention_s)
    if not old:
        return 0
    tbl.maintenance.expire_snapshots().by_ids(old).commit()
    return _remove_orphans(get_catalog(settings).load_table((settings.namespace, table)))[1]


def release(settings: Settings, table: str) -> None:
    """Make a replicated table an ordinary Iceberg table again. Its data stays as it is."""
    from pyiceberg.exceptions import NoSuchTableError

    try:
        tbl = get_catalog(settings).load_table((settings.namespace, table))
        if POSITION in tbl.properties:
            with tbl.transaction() as tx:
                tx.remove_properties(POSITION)
    except (NoSuchTableError, FileNotFoundError):       # removed, or on a disk that isn't connected
        return
    except Exception as e:                              # S3 being away must not keep the slot in Postgres
        if s3.explain(e) is None:
            raise
