"""Moves the tables of a replication to another folder, on this computer or in S3, without a new first snapshot.

  1. copy the files of the current version, while the replication goes on     (state.reading keeps them from being deleted)
  2. hold the replication (state.lock), copy what changed since, and check every file
  3. describe the copied files as new Iceberg tables, with the same log position
  4. point the list of tables at them, all in one step, and save the new folder in the plan
  5. delete the old files, if that was asked for

Until step 4 nothing the replication uses has changed. A process that ends anywhere leaves a record (move_record.py) that
says enough for `repair` to finish the move or to undo it. Postgres isn't needed: its log waits.

Only the current version moves. Earlier ones share its files with files that are gone from it, and describe them by full
address, so they stay behind.
"""

import logging
import shutil
import sqlite3
import tempfile
import time
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path

import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.manifest import DataFile, DataFileContent

from ..connection.config import Settings, redact
from ..connection.duck import connect as connect_duckdb
from ..copies.catalog import is_s3
from ..copies.lakehouse import CDC_POSITION as POSITION
from ..copies.lakehouse import every_version, get_catalog, versions
from ..storage import iceberg_files, s3
from ..storage.transfer import check_space, copy_files
from . import background, history, move_record, state
from .destination import check_unused, prepare, resolve_folder, saved_folder, table_folder
from .main import CDC, DESTINATIONS, CDCError, UsedElsewhere, check_schedule, metadata_to_keep
from .move_record import Move
from .versions import tag

LOCK_WAIT_S = 30             # for the capture that is under way when a move begins
SMALL_REST = 32 << 20        # this much may be left to copy while the replication is held
MAX_ROUNDS = 5               # of copying before that, for tables that change faster than they are copied
SAVE_PROGRESS_S = 0.3
TRY_AGAIN_S = 600            # between attempts to delete what is left over

logger = logging.getLogger(__name__)


class Cancelled(CDCError):
    """The user cancelled the move."""


@dataclass(frozen=True)
class Preview:
    """What a move would do now."""
    source: str
    folder: str
    every_s: float
    files: int
    bytes: int


# ---------------------------------------------------------------- before

def preview(settings: Settings, folder: str, every_s: float | None = None) -> Preview:
    """What moving to `folder` would copy. Raises ValueError if it can't be moved there. Changes nothing."""
    p = _plan(settings)
    root, every_s = _check(settings, p, folder, every_s)
    if is_s3(root):
        prepare(root)                           # on this computer that would create the folder
    sizes = [f.file_size_in_bytes for t in p.tables for f in _files(_table(settings, t)).values()]
    return Preview(str(saved_folder(settings, p.folder)), str(root), every_s, len(sizes), sum(sizes))


def _plan(settings: Settings) -> state.Pipeline:
    """The replication's saved plan."""
    p = state.load(settings.warehouse)
    if p is None or p.state != "replicating":
        raise CDCError("There is no replication to move: it isn't set up, or its first snapshot isn't finished")
    return p


def _check(settings: Settings, p: state.Pipeline, folder: str, every_s: float | None) -> tuple[Path | str, float]:
    """(folder to move to, seconds between snapshots there). ValueError if it can't be used."""
    if not folder.strip():
        raise CDCError("Say where to move the tables: a full path, or s3://bucket/folder")
    root, source = resolve_folder(settings, folder), saved_folder(settings, p.folder)
    if str(root) == str(source) or (not is_s3(root) and not is_s3(source) and root.resolve() == source.resolve()):
        raise CDCError(f"The tables are in {root} already")
    check_unused(settings, root, p.tables)
    kind = _kind(root)
    if every_s is None:
        every_s = p.every_s if kind == _kind(source) else DESTINATIONS[kind][0]
    check_schedule(every_s, p.retention_s, p.history_s)
    return root, every_s


def _kind(folder: Path | str) -> str:
    """The key of DESTINATIONS for a folder."""
    return "s3" if is_s3(folder) else "local"


def _table(settings: Settings, table: str):
    """The Iceberg table as it is now."""
    try:
        return get_catalog(settings).load_table((settings.namespace, table))
    except FileNotFoundError:
        raise CDCError(f"The files of {table} can't be found, so they can't be moved. Is the disk connected?") from None


def _files(tbl) -> dict[str, DataFile]:
    """{name below the table's folder: data file} of the current version. Also those without rows, which a scan leaves
    out: an empty table has one."""
    root, found, version = f"{iceberg_files.plain(tbl.location())}/", {}, tbl.current_snapshot()
    for manifest in version.manifests(tbl.io) if version else ():
        for entry in manifest.fetch_manifest_entry(tbl.io, discard_deleted=True):
            file, path = entry.data_file, iceberg_files.plain(entry.data_file.file_path)
            if (file.content != DataFileContent.DATA or not path.startswith(root)
                    or manifest.partition_spec_id != tbl.spec().spec_id):
                raise CDCError(f"The Iceberg table {tbl.name()[-1]} was changed by another tool, so it can't be moved")
            found[path.removeprefix(root)] = file
    return found


# ---------------------------------------------------------------- the move

def move(settings: Settings, folder: str, every_s: float | None = None, delete_old: bool = False, on_progress=None) -> Move:
    """Move the replication's tables to `folder`; see the top of this file. `on_progress` is called with the Move after
    each file. If it fails or is cancelled, everything is as it was before."""
    warehouse = settings.warehouse
    _plan(settings)                                   # not set up: say so before anything is created
    with move_record.mover(warehouse):
        move_record.clear_cancel_request(warehouse)
        with ExitStack() as reading:
            with state.lock(warehouse, LOCK_WAIT_S):
                CDC(settings).check_newest()
                repair(settings, now=True)
                p = _plan(settings)
                root, every_s = _check(settings, p, folder, every_s)
                m = _begin(settings, p, root, every_s, delete_old)
                reading.enter_context(state.reading(warehouse))
            try:
                job = _Job(settings, m, p, on_progress)
                job.copy_while_running()
                with _lock_unless_cancelled(warehouse):
                    job.copy_the_rest()
                    metadata = job.describe()
                    _switch(settings, metadata)
                    _finish(settings, m)
            except BaseException as error:
                reading.close()
                _settle_after(settings, m, error)
                raise
        if m.leftovers:
            with state.lock(warehouse, LOCK_WAIT_S):
                _delete_if_newest(settings, m)
        if is_s3(m.folder) and not is_s3(m.source):
            background.restart(settings)              # so that it has the S3 login of whoever moved it
    return m


def _begin(settings: Settings, p: state.Pipeline, root: Path | str, every_s: float, delete_old: bool) -> Move:
    """Prove that the folder can be used, and record the move before anything is written there."""
    tables = {t: _table(settings, t) for t in p.tables}
    sizes = [f.file_size_in_bytes for tbl in tables.values() for f in _files(tbl).values()]
    if not is_s3(root):
        check_space(root, sum(sizes))
    prepare(root)
    before = move_record.load(settings.warehouse)
    m = Move(str(saved_folder(settings, p.folder)), str(root), every_s, delete_old, files=len(sizes), bytes=sum(sizes),
             old={t: iceberg_files.plain(tbl.location()) for t, tbl in tables.items()},
             new={t: str(table_folder(settings, root, t)) for t in tables}, leftovers=before.leftovers if before else [])
    move_record.save(settings.warehouse, m)
    return m


@contextmanager
def _lock_unless_cancelled(warehouse: Path):
    """state.lock, waiting for as long as it takes: a capture can be long. Cancelled if the user no longer wants it."""
    while True:
        _stop_if_cancelled(warehouse)
        with ExitStack() as held:
            try:
                held.enter_context(state.lock(warehouse, 1))
            except state.Busy:
                continue
            yield
            return


def _stop_if_cancelled(warehouse: Path) -> None:
    """Raise Cancelled if the user asked for it."""
    if move_record.cancel_requested(warehouse):
        raise Cancelled("The move was cancelled. The tables stay where they were")


class _Job:
    """The copying, and what was copied so far."""

    def __init__(self, settings: Settings, m: Move, p: state.Pipeline, on_progress):
        """`p` is the plan the move began with."""
        self.settings, self.move, self.plan, self.on_progress = settings, m, p, on_progress
        self.copied: dict[str, dict[str, int]] = {t: {} for t in p.tables}       # table -> {name: bytes}
        self.saved_at = 0.0

    def copy_while_running(self) -> None:
        """Copy the current version, then what is new since, until little is left."""
        for _ in range(MAX_ROUNDS):
            missing = self._missing({t: _files(_table(self.settings, t)) for t in self.plan.tables})
            if self.move.copied_files and sum(sum(names.values()) for names in missing.values()) <= SMALL_REST:
                return
            self._copy(missing)

    def copy_the_rest(self) -> None:
        """With the replication held: copy the last files, take away those that are no longer used, and check them all."""
        now = _plan(self.settings)
        if (now.slot, now.created_at) != (self.plan.slot, self.plan.created_at):
            raise CDCError("The replication was set up again while it was being moved")
        self.plan = now                                # its settings can have been changed
        self.tables = {t: _table(self.settings, t) for t in self.plan.tables}
        self.files = {t: _files(tbl) for t, tbl in self.tables.items()}
        self._copy(self._missing(self.files))
        for table, files in self.files.items():
            folder = self.move.new[table]
            iceberg_files.remove(folder, [f"{folder}/{name}" for name in self.copied[table] if name not in files])
            there = iceberg_files.listing(f"{folder}/data")
            expected = {f"{folder}/{name}": f.file_size_in_bytes for name, f in files.items()}
            if {path: there.get(path) for path in expected} != expected:
                raise CDCError(f"The copied files of {table} aren't the same as the original ones")

    def _missing(self, files: dict[str, dict[str, DataFile]]) -> dict[str, dict[str, int]]:
        """table -> {name: bytes} of the files that weren't copied yet. A data file never changes once it is written."""
        return {t: {name: f.file_size_in_bytes for name, f in found.items() if name not in self.copied[t]}
                for t, found in files.items()}

    def _copy(self, missing: dict[str, dict[str, int]]) -> None:
        """Copy these files, telling how far it is."""
        m, sizes = self.move, [size for names in missing.values() for size in names.values()]
        m.files, m.bytes = m.copied_files + len(sizes), m.copied_bytes + sum(sizes)
        self._tell(at_once=True)
        for table, names in missing.items():
            copy_files(m.old[table], m.new[table], names, self._one_copied)
            self.copied[table] |= names

    def _one_copied(self, size: int) -> None:
        """Count a file."""
        _stop_if_cancelled(self.settings.warehouse)
        self.move.copied_files += 1
        self.move.copied_bytes += size
        self._tell()

    def _tell(self, at_once: bool = False) -> None:
        """Save how far it is, for the interface, and tell the caller."""
        if at_once or time.monotonic() - self.saved_at > SAVE_PROGRESS_S:
            move_record.save(self.settings.warehouse, self.move)
            self.saved_at = time.monotonic()
        if self.on_progress:
            self.on_progress(self.move)

    def describe(self) -> dict[str, tuple[str, str]]:
        """Write Iceberg metadata for the copied files, in the new folders. Returns table -> (the metadata file the list
        of tables has now, the new one), and records what `repair` needs to know."""
        _stop_if_cancelled(self.settings.warehouse)
        m, out = self.move, {}
        kept = [s for s in history.snapshots(self.settings.warehouse) if s.keep]
        with tempfile.TemporaryDirectory(prefix="pg2lake-move-", ignore_cleanup_errors=True) as scratch:
            for table, old in self.tables.items():
                version = old.current_snapshot()
                current = version.snapshot_id if version else None
                tags = [tag(s.id) for s in kept if current and table in s.tables and s.tables[table].version == current]
                new = _describe_table(Path(scratch), old, self.files[table], m.new[table], tags,
                                      metadata_to_keep(m.every_s, self.plan.retention_s))
                m.versions[table] = {"all": [s.snapshot_id for s in old.metadata.snapshots], "old": current,
                                     "new": new.current_snapshot().snapshot_id if new.current_snapshot() else None}
                out[table] = old.metadata_location, new.metadata_location
        m.step = move_record.SWITCHING
        move_record.save(self.settings.warehouse, m)
        return out


def _describe_table(scratch: Path, old, files: dict[str, DataFile], folder: str, tags: list[str], keep_versions: int):
    """A table like `old` whose files are the copies in `folder`. No data file is written or read, except to count its
    rows. It is made in a list of tables of its own, in `scratch`, so nobody sees it yet."""
    address = folder if is_s3(folder) else f"file://{folder}"
    catalog = SqlCatalog("move", uri=f"sqlite:///{scratch / 'catalog.db'}", warehouse=f"file://{scratch}",
                         **{"py-io-impl": "pg2lake.storage.iceberg_files.TableIO"})
    try:
        catalog.create_namespace_if_not_exists("move")
        new = catalog.create_table(("move", old.name()[-1]), schema=old.schema(), location=address, partition_spec=old.spec(),
                                   sort_order=old.sort_order(),
                                   properties={**old.properties, "write.metadata.previous-versions-max": str(keep_versions)})
        if new.schema().fields != old.schema().fields:          # the numbers that data files know the columns by
            raise CDCError(f"The Iceberg table {old.name()[-1]} was changed by another tool, so it can't be moved")
        if old.current_snapshot() and not files:
            _add_empty_file(new, address)
        elif old.current_snapshot():
            with new.transaction() as tx, tx.update_snapshot(
                    snapshot_properties={POSITION: old.properties[POSITION]}).fast_append() as snapshot:
                for name, file in files.items():
                    snapshot.append_data_file(_at(file, f"{address}/{name}", new.spec().spec_id))
        if old.current_snapshot():
            for name in tags:
                new.manage_snapshots().create_tag(new.current_snapshot().snapshot_id, name).commit()
        _count_rows(new, sum(f.record_count for f in files.values()))
        return new
    finally:
        catalog.engine.dispose()


def _add_empty_file(tbl, address: str) -> None:
    """Give a table without files one that has no rows, as the first snapshot of an empty table has. Without any file it
    would have no manifest either, which PyIceberg's own functions can't handle."""
    from pyiceberg.io.pyarrow import schema_to_pyarrow

    schema, place = schema_to_pyarrow(tbl.schema(), include_field_ids=False), f"{address}/data/empty.parquet"
    if is_s3(address):
        pq.write_table(schema.empty_table(), place.removeprefix(s3.PREFIX), filesystem=s3.filesystem(place))
    else:
        path = Path(iceberg_files.plain(place))
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(schema.empty_table(), path)
    tbl.add_files([place], snapshot_properties={POSITION: tbl.properties[POSITION]})


def _at(file: DataFile, address: str, spec_id: int) -> DataFile:
    """The same data file at another address."""
    copy = DataFile(*file._data)
    copy._data[1] = address
    copy.spec_id = spec_id
    return copy


def _count_rows(tbl, expected: int) -> None:
    """CDCError if the table's files don't have that many rows, asked from the files themselves."""
    paths = [f"{iceberg_files.plain(tbl.location())}/{name}" for name in _files(tbl)]
    found = 0
    if paths:
        with connect_duckdb() as con:
            iceberg_files.let_read(con, tbl.location())
            found = con.execute("SELECT count(*) FROM read_parquet(?, hive_partitioning = false)", [paths]).fetchall()[0][0]
    if found != expected:
        raise CDCError(f"The copied files of {tbl.name()[-1]} have {found:,} rows instead of {expected:,}")


def _switch(settings: Settings, metadata: dict[str, tuple[str, str]]) -> None:
    """Point the list of tables at the new metadata files, for all tables or none. PyIceberg can only do one at a time."""
    con = sqlite3.connect(settings.warehouse / "catalog.db", timeout=30)
    try:
        with con:
            for table, (old, new) in metadata.items():
                changed = con.execute("UPDATE iceberg_tables SET metadata_location = ?, previous_metadata_location = NULL "
                                      "WHERE table_namespace = ? AND table_name = ? AND metadata_location = ?",
                                      (new, settings.namespace, table, old)).rowcount
                if changed != 1:
                    raise CDCError(f"The Iceberg table {table} was changed while it was being moved. Try again")
    finally:
        con.close()


# ---------------------------------------------------------------- after, also after a crash. All with state.lock held

def _finish(settings: Settings, m: Move) -> None:
    """The tables are switched: correct everything that refers to the old folder. Doing it twice is harmless."""
    p = _plan(settings)
    p.folder, p.destination, p.every_s = m.folder, _kind(m.folder), m.every_s
    state.save(settings.warehouse, p)
    history.after_move(settings.warehouse, m.versions, history.DELETED if m.delete_old else history.LEFT)
    if m.delete_old:
        m.leftovers = [*m.leftovers, *m.old.values()]
    m.step, m.finished_at = move_record.DONE, time.time()
    move_record.save(settings.warehouse, m)


def _is_switched(settings: Settings, m: Move) -> bool:
    """Does the list of tables point at the new folders?"""
    now = {t: iceberg_files.plain(place).rpartition("/metadata/")[0] for t, place in versions(settings)}
    return bool(m.new) and all(now.get(t) == folder for t, folder in m.new.items())


def _settle(settings: Settings, m: Move, step: str, message: str) -> None:
    """End a move that was cut short: finish it if the tables are switched, else undo it."""
    if _is_switched(settings, m) and state.load(settings.warehouse):
        _finish(settings, m)
        return
    m.step, m.message, m.finished_at = step, message, time.time()
    m.leftovers = [*m.leftovers, *m.new.values()]
    move_record.save(settings.warehouse, m)


def _settle_after(settings: Settings, m: Move, error: BaseException) -> None:
    """_settle in the process that made the move, and delete the copied files."""
    if isinstance(error, (Cancelled, KeyboardInterrupt)):
        step, message = move_record.CANCELLED, ""
    else:
        reason = s3.explain(error) or str(error) or type(error).__name__
        step, message = move_record.FAILED, redact(reason, settings.dsn, settings.kind)
    try:
        with state.lock(settings.warehouse, LOCK_WAIT_S):
            _settle(settings, m, step, message)
            _delete_if_newest(settings, m)
    except state.Busy:
        logger.warning("the copied files are deleted by the next run")


def needs_repair(settings: Settings) -> bool:
    """Is there a move that didn't end, or files left over from one?"""
    m = move_record.load(settings.warehouse)
    return m is not None and bool(m.unfinished or m.leftovers)


def repair(settings: Settings, now: bool = False) -> None:
    """Finish or undo a move whose process ended in the middle, and delete files that are still left over from one. Every
    run calls it. With `now`, also if deleting them failed a moment ago. The caller holds state.lock, and
    move_record.mover too if this process has it."""
    if not needs_repair(settings):
        return
    m = move_record.load(settings.warehouse)
    if m.unfinished:
        _settle(settings, m, move_record.FAILED, "The move was interrupted")
    if m.leftovers and (now or time.time() - m.tried_at > TRY_AGAIN_S):
        _delete_leftovers(settings, m)


def _delete_leftovers(settings: Settings, m: Move) -> None:
    """Delete the folders of tables that are no longer needed: only their data/ and metadata/. What can't be deleted now
    is tried again by a later run."""
    if state.being_read(settings.warehouse):
        return
    used = {iceberg_files.plain(place).rpartition("/metadata/")[0] for _, _, place in every_version(settings)}
    left = []
    for folder in m.leftovers:
        try:
            if folder not in used:
                _delete_table(folder)
        except (s3.S3Error, OSError) as error:
            left.append(folder)
            m.tried_at = time.time()
            logger.warning("can't delete %s yet: %s", folder, error)
    m.leftovers = left
    move_record.save(settings.warehouse, m)


def _delete_if_newest(settings: Settings, m: Move) -> None:
    """_delete_leftovers after a move, which can have taken hours: another copy of the project may have gone on since, and need
    the old files. Then they stay, and the next run says why it can't go on. They also stay if the source can't be asked now:
    the next run deletes them. Neither is an error of the move, which has ended by now."""
    cdc = CDC(settings)
    try:
        cdc.check_newest()
    except (UsedElsewhere, *cdc.source.CONNECTION_ERRORS) as error:
        logger.warning("files left over from the move aren't deleted now: %s", redact(str(error), settings.dsn, settings.kind))
        return
    _delete_leftovers(settings, m)


def _delete_table(folder: str) -> None:
    """Delete one table's own files."""
    if is_s3(folder):
        iceberg_files.remove_table(folder)
        return
    for part in ("data", "metadata"):
        if (path := Path(folder) / part).exists():
            shutil.rmtree(path)
    for empty in (Path(folder), Path(folder).parent):
        if empty.is_dir() and not any(empty.iterdir()):
            empty.rmdir()
