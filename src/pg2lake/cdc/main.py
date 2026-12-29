"""The CDC pipeline: check -> init (slot, then first snapshot) -> run, again and again -> drop.

    cdc = CDC(settings)
    cdc.check(["orders"])          # what is missing, if anything; reads only
    cdc.init(["orders"])           # prepares the source's log, takes the first snapshot
    cdc.run_once()                 # apply everything committed so far
    cdc.snapshot("before import")  # the same, recorded and kept as a manual snapshot
    cdc.start()                    # run_once() every `every_s` seconds, until stop()
    cdc.configure(every_s=300)     # change the schedule or how long history is kept
    cdc.move("s3://bucket/cdc")    # keep the tables in another folder from now on
    cdc.drop()                     # leave the source as it was before; the copies stay

This is one replication. A connection can have several, each with a workspace of its own as its settings:
CDC(workspaces.workspace(settings, "backup")).

One round: fetch changes, commit them to each Iceberg table together with their log position, then
confirm the position to the source. A crash anywhere repeats changes at worst, and those are skipped by
the position each table holds. recorder.py records what each round captured. See docs/cdc.md.

Nothing here knows which kind of database the source is: `self.source` is its log module (sources/logs.py).
"""

import hashlib
import logging
import re
import shutil
import threading
import time
from contextlib import contextmanager, nullcontext

from ..connection import workspaces
from ..connection.config import Settings, redact, source_id
from ..connection.connections import connection_id
from ..copies.catalog import is_s3
from ..copies.lakehouse import list_tables
from ..doctor.health import parse_size
from ..sources import LABELS, logs
from ..sources.changes import Check, LogBroken, LogStatus, ReadElsewhere
from ..storage import s3
from . import change_log, history, iceberg, move_record, state, versions
from .batch import Batch, LoggedChange, SchemaChanged, describe_change
from .destination import check_unused, prepare, resolve_folder, saved_folder
from .recorder import Recorder, record_first_snapshot, recover

FORMATS = ("iceberg",)
# Where tables can go -> (seconds between snapshots, target file size) unless the user chooses. Changing one row rewrites
# its whole file, which in S3 also means downloading and uploading it: smaller files, less often.
DESTINATIONS = {"local": (60, "64MB"), "s3": (300, "32MB")}
HELD_WARNING = 1 << 30       # WAL held on the server that is worth a warning
BUSY_RETRY_S = 2             # when another process is working on the same tables
POLL_S = 1                   # how often a waiting start() looks for a new schedule or a stop request
TURN_S = 0.25                # start() always leaves the tables alone this long between captures. Whoever waits for
                             # state.lock looks every 0.1 s (SQLite), and would miss a shorter pause again and again
RESULT_COUNTS = ("changes", "rows_written", "keys", "files_rewritten", "files_added", "bytes_written",
                 "bytes_read")


class CDCError(ValueError):
    """Replication can't start or continue; the message says why and what to do."""


class UsedElsewhere(CDCError):
    """Another copy of this project folder has gone on with the replication, so this one must not."""


class NotReady(CDCError):
    """The copy couldn't be brought to the source's present moment within the time limit. Trying again later can help."""


class S3Unavailable(CDCError):
    """S3 can't be used right now. Nothing is lost: the next run continues where the last one ended."""


@contextmanager
def _s3_explained():
    """Turn the errors of the libraries that use S3 into one that says what is wrong."""
    try:
        yield
    except CDCError:
        raise
    except Exception as e:
        if why := s3.explain(e):
            raise S3Unavailable(why) from e
        raise


class CDC:
    """Keeps Iceberg copies of a database's tables up to date: one replication, of those a connection has."""

    def __init__(self, settings: Settings):
        """Works on the pipeline saved in the settings' warehouse folder, if there is one. The project's own settings are
        those of the replication called "main"; connection/workspaces.py gives the settings of the others."""
        if settings.kind not in logs.LOGS:
            raise CDCError(f"CDC supports {', '.join(LABELS[k] for k in logs.LOGS)} only for now, not {settings.kind}")
        self.settings, self.name, self.source = settings, workspaces.name_of(settings), logs.of(settings)
        self.logger = logging.getLogger(__name__)
        self._stop = threading.Event()

    # ---- plan and first snapshot

    def check(self, tables: list[str]) -> list[Check]:
        """What CDC needs from this database, and whether it's there. Changes nothing."""
        with self.source.connect(self.settings) as conn:
            return self.source.check(conn, self.settings.schema, tables)

    def init(self, tables: list[str], format: str = "iceberg", destination: str = "", folder: str = "",
             every_s: float | None = None, retention_s: float = 3600, history_s: float = 30 * 86400,
             target_file_size: str | None = None, replace: bool = False) -> dict[str, int]:
        """Prepare the source's log (in Postgres: a publication and a slot), then take the first snapshot at exactly
        one position in it. Returns rows per table. Undone completely if it fails.

        `folder` is where the tables are written, by default the project's warehouse folder. For S3, give
        "s3://bucket/folder". The defaults of `every_s` and `target_file_size` depend on it (DESTINATIONS)."""
        workspace = self.settings.warehouse
        new = self.name != workspaces.MAIN and not workspace.exists()
        try:
            return self._init(tables, format, destination, folder, every_s, retention_s, history_s, target_file_size, replace)
        except state.Busy:
            raise
        except BaseException:
            if new and state.load(workspace) is None and not list_tables(self.settings):          # nothing came of it, so it shouldn't be listed anywhere
                shutil.rmtree(workspace, ignore_errors=True)
            raise

    def _init(self, tables: list[str], format: str, destination: str, folder: str, every_s: float | None, retention_s: float,
              history_s: float, target_file_size: str | None, replace: bool) -> dict[str, int]:
        """init, without removing a new workspace after a failure."""
        from ..copies import catalog

        s, tables = self.settings, list(dict.fromkeys(tables))
        if format not in FORMATS:
            raise CDCError(f"CDC can keep {', '.join(FORMATS)} up to date, not {format}. "
                           f"Use `pg2lake convert --formats {format}` for a full copy.")
        place = "s3" if is_s3(folder.strip()) else "local"
        if (destination or place) not in DESTINATIONS:
            raise CDCError(f"Destination {destination!r} is not supported yet, only {', '.join(DESTINATIONS)}")
        if destination and destination != place:
            raise CDCError("For S3, give the folder as s3://bucket/folder" if destination == "s3" else
                           f"{folder} is in S3, not local")
        destination = place
        every_s = DESTINATIONS[place][0] if every_s is None else every_s
        target_file_size = target_file_size or DESTINATIONS[place][1]
        if not tables:
            raise CDCError("Name at least one table")
        check_schedule(every_s, retention_s, history_s)
        if bad := [t for t in tables if "/" in t or "\\" in t or '"' in t or t.startswith(".")]:
            raise CDCError(f"Can't replicate {bad[0]!r}: the table name becomes a folder name")
        target_bytes = parse_size(target_file_size)
        root = resolve_folder(s, folder)

        with _s3_explained(), state.lock(s.warehouse), self.source.connect(s) as conn:
            old = state.load(s.warehouse)
            if old and old.state == "replicating":
                raise CDCError(f"The replication {self.name} is already set up for {', '.join(old.tables)}. "
                               f"Run `{self._command('drop')}` first to change the tables, or give the new one a name of its "
                               "own (--replication NAME).")
            if old:                                   # a first snapshot that was killed
                self.check_newest(conn)
                self._undo(conn, old)
            if failed := [c for c in self.source.check(conn, s.schema, tables) if not c.ok]:
                raise CDCError("Not ready for CDC:\n" + "\n".join(f"  {c.name}: {c.detail}" for c in failed))
            exist = sorted(set(tables) & set(list_tables(s)))
            if exist and not replace:
                raise CDCError(f"Iceberg table already exists: {', '.join(exist)}. "
                               "Pass --replace to replace it (copies in out/ are not touched).")
            check_unused(s, root, tables)
            prepare(root)
            project = workspaces.project(s)
            claimed = [w for w in dict.fromkeys((project.warehouse, s.warehouse))
                       if catalog.claim(w, source_id(s), connection_id(s))]

            found = [self.source.describe_table(conn, s.schema, t) for t in tables]
            p = state.Pipeline(columns={t.name: t.columns for t in found},
                               types={t.name: t.types for t in found}, keys={t.name: t.keys for t in found},
                               format=format, destination=destination, folder=str(root), every_s=every_s, retention_s=retention_s,
                               history_s=history_s)
            try:
                began = time.perf_counter()
                with state.setup_lock(project.warehouse):
                    self.source.plan(conn, s.schema, p, self._name(), self._other_plans())
                    state.save(s.warehouse, p)        # first, so a killed init can be cleaned up
                    self.source.prepare(conn, s.schema, p)
                with self.source.first_snapshot(s, conn, p) as (position, captured_at, con):
                    p.position = position             # so that another copy of this folder that goes on is noticed
                    state.save(s.warehouse, p)
                    self.logger.info("taking the first snapshot at %s", self.source.position_text(position))
                    rows = iceberg.write_snapshots(s, tables, root, con, target_bytes)
                for t in found:                       # an ALTER TABLE during the snapshot
                    self._same_columns(conn, t.name, t.columns)
                if is_s3(root):
                    iceberg.upload_snapshots(s, tables, root)
                for t in tables:
                    iceberg.create_table(s, t, root, position, target_bytes, keep_versions=metadata_to_keep(p.every_s, p.retention_s))
                p.state, p.position = "replicating", position
                state.save(s.warehouse, p)
                record_first_snapshot(s, rows, captured_at, position, time.perf_counter() - began)
            except BaseException:
                self._undo(conn, p)
                for warehouse in claimed:
                    catalog.release(warehouse)
                raise
        return rows

    def _name(self) -> str:
        """What this replication is called in the source: readable, and different for every replication of every project."""
        schema = self.settings.schema.lower()
        text = schema if self.name == workspaces.MAIN else f"{schema[:20]}_{self.name}"
        slug = re.sub(r"[^a-z0-9_]+", "_", text)[:40]
        return f"pg2lake_{slug}_{hashlib.sha256(str(self.settings.warehouse).encode()).hexdigest()[:8]}"

    def _command(self, action: str) -> str:
        """The command for an action on this replication."""
        return f"pg2lake cdc {action}" + ("" if self.name == workspaces.MAIN else f" --replication {self.name}")

    def _start_over(self) -> str:
        """What to do when a copy can't be continued."""
        return (f"The copy stays at its last position. To start over, run `{self._command('drop')}`, then "
                f"`{self._command('init')} ... --replace`.")

    def _other_plans(self) -> list[state.Pipeline]:
        """The plans of this connection's other replications."""
        return [p for s in workspaces.every(self.settings).values()
                if s.warehouse != self.settings.warehouse and (p := state.load(s.warehouse))]

    def _undo(self, conn, p: state.Pipeline) -> None:
        """Take back what was prepared in the source and forget the pipeline. The Iceberg tables
        stay, as ordinary ones."""
        with state.setup_lock(workspaces.project(self.settings).warehouse):
            self.source.undo(conn, self.settings.schema, p)
        iceberg.clear_staging(self.settings, p.tables, saved_folder(self.settings, p.folder), p.state != "replicating")
        for t in p.tables:
            iceberg.release(self.settings, t)
        state.delete(self.settings.warehouse)

    def _same_columns(self, conn, table: str, columns: list) -> None:
        """Stop if the source table no longer has these columns."""
        now = self.source.describe_table(conn, self.settings.schema, table).columns
        if [tuple(c) for c in now] != [tuple(c) for c in columns]:
            raise CDCError((f"Table {table} no longer exists. " if not now else
                            f"The columns of {table} changed: {describe_change(columns, now)}. ") + self._start_over())

    # ---- replication

    def run_once(self) -> dict:
        """Apply every change committed before now. Returns what was done, per table."""
        return self._capture(history.SCHEDULED, "")

    def snapshot(self, name: str = "") -> history.Snapshot:
        """Take a manual snapshot: apply every change committed before now, and keep this version of
        every table until delete_snapshot(). Recorded even if nothing changed."""
        run = self._capture(history.MANUAL, name.strip(), wait_s=10)
        return history.snapshot(self.settings.warehouse, run["snapshot_id"])

    def delete_snapshot(self, snapshot_id: int) -> None:
        """Delete a snapshot's record and stop keeping its data. The change log is not affected."""
        warehouse = self.settings.warehouse
        with _s3_explained(), state.lock(warehouse, wait_s=10):
            found = history.snapshot(warehouse, snapshot_id)
            if found is None:
                raise CDCError(f"There is no snapshot {snapshot_id}")
            for table in found.tables:
                versions.release(self.settings, table, snapshot_id)
            history.delete_snapshot(warehouse, snapshot_id)

    def _capture(self, kind: str, name: str, wait_s: float = 0) -> dict:
        """One capture, under the lock. A failure is saved too, so status() can show it."""
        s = self.settings
        with state.lock(s.warehouse, wait_s):
            return self._run_noting_errors(kind, name)

    def catch_up(self, position: int, deadline: float) -> None:
        """Apply the changes committed before `position`, and none after it. The caller holds state.lock. NotReady if
        there are still some left at `deadline` (time.monotonic()): what was applied stays."""
        self._run_noting_errors(history.SCHEDULED, "", position, deadline)

    def _run_noting_errors(self, kind: str, name: str, until: int | None = None, deadline: float | None = None) -> dict:
        """_run, with a failure saved for status()."""
        s = self.settings
        try:
            self._repair_move()
            p = self._pipeline()
            with _s3_explained():
                return self._run(p, kind, name, until, deadline)
        except NotReady:
            raise
        except Exception as e:
            p = state.load(s.warehouse)
            if p is None or p.state != "replicating":
                raise
            p.last_error = {"at": time.time(), "message": redact(str(e) or type(e).__name__, s.dsn, s.kind)}
            state.save(s.warehouse, p)
            raise

    def _run(self, p: state.Pipeline, kind: str, name: str, until: int | None = None, deadline: float | None = None) -> dict:
        """Read the log in rounds until position `until`, by default the one it has now, applying each round."""
        s, start = self.settings, time.perf_counter()
        with self.source.connect(s) as conn:
            self._check_source(conn, p)
            applied = {t: iceberg.position(s, t) for t in p.tables}
            recover(s, p.tables, applied)
            now, captured_at = self.source.current_position(conn)
            until = now if until is None else until
            if (ahead := max(applied.values())) > until:
                raise CDCError(f"The copy is at log position {self.source.position_text(ahead)}, after {LABELS[s.kind]}'s own "
                               f"({self.source.position_text(until)}), so this isn't the server it was made from. "
                               + self._start_over())
            recorder = Recorder(s, kind, name, captured_at, until)
            transactions, done = 0, {}
            while (batch := self._read_batch(conn, p, applied, until)).end_lsn is not None:
                self._apply_batch(p, batch, applied, recorder, done)
                transactions += batch.transactions
                self._confirm(conn, p, batch.end_lsn)
                if deadline is not None and time.monotonic() > deadline and p.position < until:
                    raise NotReady("there are too many changes to apply in that time; the copy is catching up")
            # Everything up to `until` is applied, or belongs to other tables: let that part go too.
            self._confirm(conn, p, max(p.position, until))
            seconds = round(time.perf_counter() - start, 3)
            snapshot = recorder.finish(p.tables, seconds, transactions)
            self._clean_up(p, list(done))
            held = self.source.status(conn, p).held_bytes or 0
        p.last_run = {"at": time.time(), "seconds": seconds, "transactions": transactions, "tables": done,
                      "held_bytes": held, "snapshot_id": snapshot.id if snapshot else None}
        p.last_error = None
        state.save(s.warehouse, p)
        if held > HELD_WARNING:
            self.logger.warning("%s is holding %.1f GB of its log for this replication", LABELS[s.kind], held / (1 << 30))
        return p.last_run

    def _confirm(self, conn, p: state.Pipeline, position: int) -> None:
        """Everything before `position` is applied: note it here, and only then let the source delete that part of its log. In
        this order a crash can't leave the source ahead of us, so if it is, another copy of this folder has read on."""
        p.position = position
        state.save(self.settings.warehouse, p)
        self.source.confirm(conn, p, position)

    def _broken(self, error: LogBroken) -> CDCError:
        """Why replication can't go on, with what to do about it."""
        if isinstance(error, ReadElsewhere):
            return UsedElsewhere(f"{error}. Use the newest copy of the project, on one computer only. If it no longer exists, run "
                                 f"`{self._command('drop')} --force`, then `{self._command('init')} ... --replace`.")
        return CDCError(f"{error}. " + self._start_over())

    def _check_source(self, conn, p: state.Pipeline) -> None:
        """Stop with the reason if changes were lost or the tables are no longer the ones copied."""
        schema = self.settings.schema
        try:
            self.source.check_log(conn, schema, p)
            for t in p.tables:
                self._same_columns(conn, t, p.columns[t])
                self.source.check_table(conn, schema, p, t)
        except LogBroken as e:
            raise self._broken(e) from None

    def _read_batch(self, conn, p: state.Pipeline, applied: dict[str, int], until: int) -> Batch:
        """The next round of whole transactions. Its end_lsn is None when there are no more."""
        batch = Batch(self.settings.schema, p.columns, p.keys, applied)
        try:
            for lsn, message, raw in self.source.read_round(conn, p, until):
                batch.add(message, lsn, raw)
        except SchemaChanged as e:
            raise CDCError(f"{e}. " + self._start_over()) from None
        except LogBroken as e:
            raise self._broken(e) from None
        return batch

    def _apply_batch(self, p: state.Pipeline, batch: Batch, applied: dict[str, int], recorder: Recorder,
                     done: dict[str, dict]) -> None:
        """Commit one round to each table and record it. Updates `applied`, and the totals in `done`."""
        for table, changes in batch.tables.items():
            path = recorder.change_file(table, batch.end_lsn)
            result = iceberg.apply(self.settings, table, changes, p.columns[table], p.types[table], p.keys[table],
                                   batch.end_lsn, recorder.snapshot.id, path)
            recorder.applied(table, path, batch.end_lsn)
            applied[table] = batch.end_lsn
            totals = done.setdefault(table, dict.fromkeys(RESULT_COUNTS, 0))
            for name in RESULT_COUNTS:
                totals[name] += result[name]
            self.logger.info("%s: %s", table, result)

    def _clean_up(self, p: state.Pipeline, changed: list[str]) -> None:
        """Remove past versions, snapshot records and change-log files older than the settings allow."""
        if not state.being_read(self.settings.warehouse):       # then the next run does it
            for table in p.tables:
                iceberg.tidy(self.settings, table, p.retention_s)
        for table in changed:
            change_log.merge_small_files(self.settings, table)
        oldest = time.time() - p.history_s
        change_log.delete_before(self.settings, oldest)
        history.delete_snapshots_before(self.settings.warehouse, oldest)

    def pending(self, limit: int = 200) -> list[tuple[str, LoggedChange]]:
        """(table, change) for changes waiting in the source's log, oldest first, without applying them."""
        with _s3_explained(), state.lock(self.settings.warehouse, wait_s=10), self.source.connect(self.settings) as conn:
            p = self._pipeline()
            until, _ = self.source.current_position(conn)
            applied = {t: iceberg.position(self.settings, t) for t in p.tables}
            batch = Batch(self.settings.schema, p.columns, p.keys, applied)
            try:
                for lsn, message, raw in self.source.read_round(conn, p, until, limit):
                    batch.add(message, lsn, raw)
                    if sum(t.changes for t in batch.tables.values()) >= limit:
                        break
                self.source.check_log(conn, self.settings.schema, p)      # a reading that stops early hasn't checked it
            except SchemaChanged as e:
                raise CDCError(f"{e}. " + self._start_over()) from None
            except LogBroken as e:
                raise self._broken(e) from None
        found = [(table, change) for table, b in batch.tables.items() for change in b.log]
        return sorted(found, key=lambda item: (item[1].entry.commit_lsn, item[1].entry.number))

    # ---- schedule

    def configure(self, every_s: float | None = None, retention_s: float | None = None,
                  history_s: float | None = None) -> state.Pipeline:
        """Change the schedule or how long history is kept; None leaves a setting as it is. A running
        start(), in any process, picks the new schedule up within a second or two."""
        with _s3_explained(), state.lock(self.settings.warehouse, wait_s=10):
            self._repair_move()
            p = self._pipeline()
            p.every_s = p.every_s if every_s is None else every_s
            p.retention_s = p.retention_s if retention_s is None else retention_s
            p.history_s = p.history_s if history_s is None else history_s
            check_schedule(p.every_s, p.retention_s, p.history_s)
            for table in p.tables:
                iceberg.set_kept_metadata(self.settings, table, metadata_to_keep(p.every_s, p.retention_s))
            state.save(self.settings.warehouse, p)
        return p

    # ---- moving to another folder

    def move(self, folder: str, every_s: float | None = None, delete_old: bool = False, on_progress=None) -> move_record.Move:
        """Move the tables to another folder, on this computer or "s3://bucket/folder", and go on from the same log position.
        The replication can keep running; it waits for a moment at the end.

        Rows of earlier snapshots stay behind; with `delete_old` they are deleted with the other old files. `every_s` is
        kept, or becomes the default of the new place if that is another kind (DESTINATIONS). `on_progress` is called
        after each file, with what is returned at the end. After an error everything is as it was."""
        from . import move

        with _s3_explained():
            return move.move(self.settings, folder, every_s, delete_old, on_progress)

    def move_preview(self, folder: str, every_s: float | None = None):
        """What move() would copy: source, folder, every_s, files, bytes. An error if it can't be moved there."""
        from . import move

        with _s3_explained():
            return move.preview(self.settings, folder, every_s)

    def _repair_move(self, force: bool = False) -> None:
        """Finish or undo a move that was cut short. The caller holds state.lock, so none can begin meanwhile. It deletes files,
        which another copy of this folder may have gone on with: UsedElsewhere first, unless `force`."""
        from . import move

        if move_record.active(self.settings.warehouse) or not move.needs_repair(self.settings):
            return
        if not force:
            self.check_newest()
        move.repair(self.settings)

    def check_newest(self, conn=None) -> None:
        """UsedElsewhere if another copy of this folder has gone on with the replication. For everything that deletes files or
        the slot. `conn` is a connection to the source, if there is one already."""
        with nullcontext(conn) if conn is not None else self.source.connect(self.settings) as conn:
            if self._read_elsewhere(conn):
                raise UsedElsewhere("Another copy of this project has gone on with this replication, on another computer or before a "
                                    "backup was put back, and this would disturb it. Use the newest copy. If it no longer exists, "
                                    f"run `{self._command('drop')} --force`.")

    def _read_elsewhere(self, conn, log: LogStatus | None = None) -> bool:
        """Has another copy of this folder read on? The plan is loaded after the source was asked: a run that goes on
        meanwhile saves its position before it confirms it, so it can't be taken for another copy."""
        p = state.load(self.settings.warehouse)
        if p is None:
            return False
        log = log or self.source.status(conn, p)
        now = state.load(self.settings.warehouse)
        return now is not None and now.is_behind(log.confirmed)

    # ---- the schedule's loop

    def start(self, on_run=None) -> None:
        """Run every `every_s` seconds until stop() is called (from another thread or a signal handler) or
        another process calls background.stop(). A lost connection to the source or S3 is retried at the next interval; any
        other error ends it. `on_run` is called with each result, or with the connection error."""
        warehouse = self.settings.warehouse
        self._pipeline()                                  # not set up: say so before taking the lock
        self._stop.clear()
        with state.runner(warehouse):
            state.clear_stop_request(warehouse)
            self.logger.info("CDC started")
            while not self._stopping():
                began, wait_s = time.monotonic(), None
                try:
                    result = self.run_once()
                except (*self.source.CONNECTION_ERRORS, ConnectionError) as e:
                    self.logger.warning("can't reach %s, will retry: %s", LABELS[self.settings.kind], type(e).__name__)
                    result = e
                except S3Unavailable as e:
                    self.logger.warning("%s. Will retry; until then %s keeps its log", e, LABELS[self.settings.kind])
                    result = e
                except state.Busy as e:                   # a manual snapshot, or doctor --apply
                    self.logger.warning("%s", e)
                    result, wait_s = e, BUSY_RETRY_S
                if on_run:
                    on_run(result)
                self._wait_for_next(began, wait_s)
        self.logger.info("CDC stopped")

    def _stopping(self) -> bool:
        """Has this process or another one asked start() to end?"""
        return self._stop.is_set() or state.stop_requested(self.settings.warehouse)

    def _wait_for_next(self, began: float, wait_s: float | None) -> None:
        """Wait until the next capture is due, counted from `began`, but at least TURN_S. Follows changes to the schedule."""
        turn_ends = time.monotonic() + TURN_S
        while not self._stopping():
            p = state.load(self.settings.warehouse)
            every_s = wait_s if wait_s is not None or p is None else p.every_s
            remaining = max(began + (every_s or 0), turn_ends) - time.monotonic()
            if remaining <= 0:
                return
            self._stop.wait(min(remaining, POLL_S))

    def stop(self) -> None:
        """End start() after the current run."""
        self._stop.set()

    # ---- status and removal

    def _pipeline(self) -> state.Pipeline:
        """The saved pipeline, or an error if there is none that finished its first snapshot."""
        p = state.load(self.settings.warehouse)
        if p is None or p.state != "replicating":
            raise CDCError(f"CDC is not set up here. Run `{self._command('init')} TABLE ...` first.")
        return p

    def status(self, look_in_tables: bool = True) -> dict:
        """Tables, positions, the last run, and how much log the source is holding for this pipeline. Each table's own
        position is in its files, which can be in S3: without `look_in_tables` it is left empty."""
        if (p := state.load(self.settings.warehouse)) and p.state != "replicating":
            self.check_newest()                       # the better reason why there is nothing to show
        p = self._pipeline()
        with self.source.connect(self.settings) as conn:
            log = self.source.status(conn, p)
            elsewhere = self._read_elsewhere(conn, log)
            now, _ = self.source.current_position(conn)
        text = self.source.position_text
        return {"name": self.name, "slot": p.slot, "publication": p.publication, "format": p.format, "destination": p.destination,
                "folder": p.folder or str(self.settings.warehouse),
                "every_s": p.every_s, "retention_s": p.retention_s, "history_s": p.history_s,
                "server_position": text(now), "position": text(p.position), "behind_bytes": max(0, now - p.position),
                "slot_state": log.state, "read_elsewhere": elsewhere, "held_bytes": log.held_bytes or 0, "last_run": p.last_run,
                "last_error": p.last_error, "move": self._move_under_way(), "running": state.runner_active(self.settings.warehouse),
                "tables": {t: self._shown_position(t) if look_in_tables else "" for t in p.tables}}

    def _move_under_way(self) -> dict | None:
        """How far a move to another folder is, if there is one now."""
        m = move_record.load(self.settings.warehouse)
        if m is None or not m.unfinished or not move_record.active(self.settings.warehouse):
            return None
        return {name: getattr(m, name) for name in ("folder", "files", "copied_files", "bytes", "copied_bytes")}

    def _shown_position(self, table: str) -> str:
        """A table's position as text. S3 being away is no error here: how much log the source keeps matters most then."""
        try:
            return self.source.position_text(iceberg.position(self.settings, table))
        except Exception as e:
            if s3.explain(e) is None:
                raise
            return "unknown (S3 can't be read)"

    def drop(self, force: bool = False) -> list[str]:
        """Leave the source as it was before replication and forget the pipeline. The Iceberg tables
        stay as they are, no longer updated. Returns their names. If another copy of this folder has gone on with the
        replication, this would end it there too: UsedElsewhere, unless `force`."""
        with state.lock(self.settings.warehouse):
            self._repair_move(force)
            p = state.load(self.settings.warehouse)
            if p is None:
                raise CDCError("CDC is not set up here, so there is nothing to drop.")
            with self.source.connect(self.settings) as conn:
                if not force:
                    self.check_newest(conn)
                self._undo(conn, p)
        return p.tables


def check_schedule(every_s: float, retention_s: float, history_s: float) -> None:
    """Refuse a schedule that can't work."""
    if every_s <= 0 or retention_s < 0 or history_s < 0:
        raise CDCError("The interval must be above 0, and the times to keep history can't be negative")


def metadata_to_keep(every_s: float, retention_s: float) -> int:
    """How many metadata files a table needs, so queries that opened an older one keep working."""
    return int(retention_s / every_s) + 20

