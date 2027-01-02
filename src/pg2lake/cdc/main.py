"""The CDC pipeline: check -> init (slot, then first snapshot) -> run, again and again -> drop.

    cdc = CDC(settings)
    cdc.check(["orders"])          # what is missing, if anything; reads only
    cdc.init(["orders"])           # prepares the source's log, takes the first snapshot
    cdc.run_once()                 # apply everything committed so far
    cdc.snapshot("before import")  # the same, recorded and kept as a manual snapshot
    cdc.start()                    # run_once() every `every_s` seconds, until stop()
    cdc.configure(every_s=300)     # change the schedule or how long history is kept
    cdc.move("s3://bucket/cdc")    # keep the tables in another folder from now on
    cdc.start_over()               # copy all tables again, after changes were lost or a table was altered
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
import math
import re
import shutil
import sqlite3
import threading
import time
from contextlib import ExitStack, contextmanager, nullcontext
from functools import partial
from pathlib import Path

from pyiceberg.exceptions import NoSuchTableError

from ..connection import workspaces
from ..connection.config import Settings, redact, source_id
from ..connection.connections import connection_id
from ..copies.catalog import is_s3
from ..copies.lakehouse import list_tables
from ..maintenance.health import parse_size
from ..formatting import duration_label, local_time
from ..sources import LABELS, logs
from ..sources import list_tables as source_tables
from ..sources.changes import Check, LogBroken, LoginRefused, LogStatus, LogWaits, ReadElsewhere
from ..storage import disk_space, s3
from . import change_log, history, iceberg, move_record, out_of_date, state, versions
from .batch import Batch, LoggedChange, SchemaChanged, describe_change
from .destination import check_unused, prepare, resolve_folder, saved_folder
from .recorder import Recorder, delete_unapplied, record_first_snapshot, recover

FORMATS = ("iceberg",)
# Where tables can go -> (seconds between snapshots, target file size) unless the user chooses. Changing one row rewrites
# its whole file, which in S3 also means downloading and uploading it: smaller files, less often.
DESTINATIONS = {"local": (60, "64MB"), "s3": (300, "32MB")}
HELD_WARNING = 1 << 30       # WAL held on the server that is worth a warning
RUNNER_WAIT_S = 60           # for a manual snapshot of another process to end, so that start() can save the log itself
BUSY_RETRY_S = 2             # when another process is working on the same tables
POLL_S = 1                   # how often a waiting start() looks for a new schedule or a stop request
TURN_S = 0.25                # start() always leaves the tables alone this long between captures. Whoever waits for
                             # state.lock looks every 0.1 s (SQLite), and would miss a shorter pause again and again
RESULT_COUNTS = ("changes", "rows_written", "keys", "files_rewritten", "files_added", "bytes_written",
                 "bytes_read")


class CDCError(ValueError):
    """Replication can't start or continue; the message says why and what to do."""


class NeedsNewCopy(CDCError):
    """The copies can't be continued, only made again (CDC.start_over). `reason` says why, without a full stop; `how` are the
    commands for it."""

    def __init__(self, reason: str, how: str):
        """The message has both."""
        super().__init__(f"{reason}. {how}")
        self.reason = reason


class UsedElsewhere(CDCError):
    """Another copy of this project folder has gone on with the replication, so this one must not."""


class NotReady(CDCError):
    """The copy couldn't be brought to the source's present moment within the time limit. Trying again later can help."""


class S3Unavailable(CDCError):
    """S3 can't be used right now. Nothing is lost: the next run continues where the last one ended."""


class DiskFull(CDCError):
    """A disk of this computer has too little room. Nothing is lost: the next run that has room continues where the last one ended."""


@contextmanager
def _explained(warehouse: Path, advice=lambda: ""):
    """Turn what libraries say when S3 can't be used or the disk is full into an error that says what is wrong. `advice()` is
    what to do about a full disk."""
    try:
        yield
    except CDCError:
        raise
    except Exception as e:
        if why := s3.explain(e):
            raise S3Unavailable(why) from e
        if why := disk_space.explain(e, warehouse):
            raise DiskFull(f"{why}. {advice()}".removesuffix(". ")) from e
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

    def check(self, tables: list[str] | None = None, publication: str = "") -> list[Check]:
        """What CDC needs from this database, and whether it's there. Changes nothing. Without `tables`, all are checked.
        `publication` is as in init(). If there is no connection, the checks say how far it got."""
        self._check_publication_option(publication)
        with ExitStack() as held:
            try:
                conn = held.enter_context(self.source.connect(self.settings))
            except (*self.source.CONNECTION_ERRORS, LoginRefused) as error:
                return self.source.connection_failed(self.settings, error)
            tables = source_tables(self.settings) if tables is None else tables
            return self.source.check(conn, self.settings.schema, tables, publication)

    def setup_sql(self, tables: list[str] | None = None, publication: str = "") -> tuple[list[str], str]:
        """(the SQL with which an administrator can add what check() misses, the publication to name then or ""). Changes nothing."""
        self._check_publication_option(publication)
        with self.source.connect(self.settings) as conn:
            tables = source_tables(self.settings) if tables is None else tables
            return self.source.setup_sql(conn, self.settings.schema, tables, publication)

    def undo_sql(self) -> list[str]:
        """What an administrator can run after drop() to remove what pg2lake didn't make, if nothing else uses it. Ask before drop()."""
        p = state.load(self.settings.warehouse)
        return self.source.undo_sql(self.settings, p) if p else []

    def _check_publication_option(self, publication: str) -> None:
        """Refuse the option where it means nothing."""
        if publication and not self.source.READY_MADE_PUBLICATION:
            raise CDCError(f"{LABELS[self.settings.kind]} has no publications")

    def init(self, tables: list[str], format: str = "iceberg", destination: str = "", folder: str = "",
             every_s: float | None = None, retention_s: float = 3600, history_s: float = 30 * 86400,
             target_file_size: str | None = None, replace: bool = False, log_limit: int | None = None,
             copy_again_s: float | None = None, publication: str = "", watch_sessions_s: float | None = None) -> dict[str, int]:
        """Prepare the source's log (in Postgres: a publication and a slot), then take the first snapshot at exactly
        one position in it. Returns rows per table. Undone completely if it fails.

        `folder` is where the tables are written, by default the project's warehouse folder. For S3, give
        "s3://bucket/folder". The defaults of `every_s` and `target_file_size` depend on it (DESTINATIONS). `log_limit` is for MySQL:
        the bytes that changes may take on this computer until they are applied, by default 2 GB. So is `copy_again_s`: the least
        time between two new copies of a table that foreign keys changed without a trace in MySQL's log, by default an hour. And `watch_sessions_s`:
        how often to look for sessions that turned MySQL's logging off, by default every second.

        `publication` is for Postgres: the name of one that an administrator made. Then pg2lake makes none and never changes a table's
        settings, and SELECT and REPLICATION are all the rights it needs. Tables in it that aren't in `tables` are ignored."""
        workspace = self.settings.warehouse
        new = self.name != workspaces.MAIN and not workspace.exists()
        try:
            rows = self._init(tables, format, destination, folder, every_s, retention_s, history_s, target_file_size, replace, log_limit,
                              copy_again_s, watch_sessions_s, publication)
        except state.Busy:
            raise
        except BaseException:
            if new and state.load(workspace) is None and not list_tables(self.settings):          # nothing came of it, so it shouldn't be listed anywhere
                shutil.rmtree(workspace, ignore_errors=True)
            raise
        self._clean_s3(folder)
        return rows

    def _clean_s3(self, folder: str) -> None:
        """The user chose a folder in S3: a moment to delete the project's old copies there, in formats pg2lake no longer has."""
        from ..copies import dropped

        if is_s3(folder.strip()):
            dropped.clean_s3(self.settings)

    def start_over(self) -> dict[str, int]:
        """Copy all tables again with the same settings, and go on from there: for when the copies can't be continued. Reads the
        tables completely. Returns rows per table. The schedule must be stopped.

        The present copies are replaced at the end, and with them the rows of earlier snapshots; the lists of snapshots and changes
        stay. If it fails or is killed, the replication is still there, to try again."""
        s = self.settings
        with _explained(self.settings.warehouse), state.lock(s.warehouse), self.source.connect(s) as conn:
            self._can_start_over(conn)
            p = state.load(s.warehouse)                # only now: finishing a move changes its folder and interval
            return self._init(p.tables, p.format, p.destination, p.folder, p.every_s, p.retention_s, p.history_s, self._file_size(p), True,
                              p.log_limit if self.source.SAVES_LOG else None,
                              None if self.source.LOGS_ALL_CHANGES else p.copy_again_s,
                              p.watch_sessions_s if self.source.CAN_HIDE_CHANGES else None, p.publication if p.ready_made else "", again=conn)

    def _file_size(self, p: state.Pipeline) -> str | None:
        """The target file size of the tables, else the one they were set up with. None, for the default, if neither is known."""
        with _explained(self.settings.warehouse):
            for t in p.tables:
                try:
                    return f"{iceberg.target_bytes(self.settings, t)}B"
                except (NoSuchTableError, FileNotFoundError, KeyError):         # KeyError: its copy failed before this was saved
                    pass
        return f"{p.target_bytes}B" if p.target_bytes else None

    def _init(self, tables: list[str], format: str, destination: str, folder: str, every_s: float | None, retention_s: float,
              history_s: float, target_file_size: str | None, replace: bool, log_limit: int | None,
              copy_again_s: float | None, watch_sessions_s: float | None, publication: str = "", again=None) -> dict[str, int]:
        """init, without removing a new workspace after a failure. `again`: in place of the replication that is there. It is then the
        connection to the source, and the caller holds state.lock and has checked _can_start_over."""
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
        self._check_options(log_limit, copy_again_s, watch_sessions_s)
        self._check_publication_option(publication)
        if bad := [t for t in tables if "/" in t or "\\" in t or '"' in t or t.startswith(".")]:
            raise CDCError(f"Can't replicate {bad[0]!r}: the table name becomes a folder name")
        target_bytes = parse_size(target_file_size)
        root = resolve_folder(s, folder)

        with (_explained(self.settings.warehouse), nullcontext() if again else state.lock(s.warehouse),
              nullcontext(again) if again else self.source.connect(s) as conn):
            old = state.load(s.warehouse)
            if old and old.state == "replicating" and not again:
                raise CDCError(f"The replication {self.name} is already set up for {', '.join(old.tables)}. "
                               f"Run `{self.command('drop')}` first to change the tables, or give the new one a name of its "
                               "own (--replication NAME).")
            if old and old.state != "replicating":    # a copy that was killed
                self.check_newest(conn)
                self._undo_earlier(conn, old)
                if not again:
                    state.delete(s.warehouse)
            if failed := [c for c in self.source.check(conn, s.schema, tables, publication)
                          if not c.ok and not (again and c.freed_by_removal)]:
                fix = self.source.setup_sql(conn, s.schema, tables, publication)[0]
                raise CDCError("Not ready for CDC:\n" + "\n".join(f"  {c.name}: {c.detail}" for c in failed)
                               + ("\n`pg2lake cdc check` with the same tables shows the SQL that an administrator can run." if fix else ""))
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
                               history_s=history_s, target_bytes=target_bytes, publication=publication)
            p.log_limit = log_limit or p.log_limit
            p.copy_again_s = p.copy_again_s if copy_again_s is None else copy_again_s
            p.watch_sessions_s = watch_sessions_s or p.watch_sessions_s
            if not again and not state.runner_active(s.warehouse):
                state.clear_stop_request(s.warehouse)          # meant for the one that was here before: this one was never stopped
            try:
                began = time.perf_counter()
                if again:                             # whichever of the two plans a kill leaves, start_over can go on from it
                    unfinished = NeedsNewCopy("Copying the tables again wasn't finished", self._start_over())
                    old.last_error = p.last_error = self._saved_error(unfinished)
                    state.save(s.warehouse, old)
                    self._undo_earlier(conn, old)
                with state.setup_lock(project.warehouse):
                    self.source.plan(conn, s.schema, p, self._name(), self._other_plans())
                    p.cascades, _ = self.source.unlogged(s, conn, p)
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
                    iceberg.create_table(s, t, root, position, target_bytes, metadata_to_keep(p.every_s, p.retention_s), p.mark)
                p.state, p.position, p.last_error = "replicating", position, None
                state.save(s.warehouse, p)
                record_first_snapshot(s, rows, captured_at, position, time.perf_counter() - began)
            except BaseException as e:
                undone = self._undone(conn, p, not again)
                if again:                             # still there, but only to be copied again
                    why = str(e).rstrip(".") or type(e).__name__
                    left = old if undone else state.load(s.warehouse) or old          # what couldn't be undone is in the saved plan
                    left.last_error = self._saved_error(NeedsNewCopy(f"Copying the tables again failed: {why}", self._start_over()))
                    state.save(s.warehouse, left)
                for warehouse in claimed if undone else ():       # a plan that is still there needs its folder
                    catalog.release(warehouse)
                raise
        return rows

    def _can_start_over(self, conn) -> None:
        """Refuse if there is nothing to copy again, or while something still works with the present copies. The caller holds
        state.lock."""
        p = state.load(self.settings.warehouse)
        if p is None or not p.needs_new_copy:
            self._pipeline()
        if state.runner_active(self.settings.warehouse):
            raise CDCError("The schedule is still running. Stop it first")
        if move_record.active(self.settings.warehouse):
            raise CDCError("The tables are being moved to another folder. Try again when that is done")
        self.check_newest(conn)
        self._repair_move()

    def changed_unlogged(self, tables: list[str]) -> bool:
        """Can something change these tables without a trace in the source's log, so that they may have to be copied again?"""
        if self.source.LOGS_ALL_CHANGES or not tables:
            return False
        with self.source.connect(self.settings) as conn:
            return bool(self.source.unlogged(self.settings, conn, state.Pipeline(dict.fromkeys(tables, []), {}, {}))[0])

    def _name(self) -> str:
        """What this replication is called in the source: readable, and different for every replication of every project."""
        schema = self.settings.schema.lower()
        text = schema if self.name == workspaces.MAIN else f"{schema[:20]}_{self.name}"
        slug = re.sub(r"[^a-z0-9_]+", "_", text)[:40]
        return f"pg2lake_{slug}_{hashlib.sha256(str(self.settings.warehouse).encode()).hexdigest()[:8]}"

    def command(self, action: str) -> str:
        """The command for an action on this replication."""
        return f"pg2lake cdc {action}" + ("" if self.name == workspaces.MAIN else f" --replication {self.name}")

    def _start_over(self) -> str:
        """What to do when a copy can't be continued."""
        return (f"The copy stays at its last position. To start over, run `{self.command('drop')}`, then "
                f"`{self.command('init')} ... --replace`.")

    def _other_plans(self) -> list[state.Pipeline]:
        """The plans of this connection's other replications."""
        return [p for s in workspaces.every(self.settings).values()
                if s.warehouse != self.settings.warehouse and (p := state.load(s.warehouse))]

    def _undone(self, conn, p: state.Pipeline, forget: bool) -> bool:
        """_undo after something failed. If that fails too, such as without a connection, it is only logged, so that the first error
        is the one that is shown. The saved plan then still has what is left in the source or in S3, and the next try removes it."""
        try:
            undone = self._undo(conn, p, False)
            if undone and forget:
                state.delete(self.settings.warehouse)
            return undone
        except Exception as error:
            self.logger.warning("could not clean up yet: %s", redact(str(error), self.settings.dsn, self.settings.kind))
            return False

    def _undo_earlier(self, conn, p: state.Pipeline) -> None:
        """_undo before a new plan takes the place of `p`. If files of an unfinished copy are left, stop here: only `p` knows the mark that
        allows to delete them (destination.mark)."""
        if not self._undo(conn, p, False):
            message = (f"Files of a copy that wasn't finished couldn't be deleted from {saved_folder(self.settings, p.folder)}. Try again "
                       f"when that is possible, or run `{self.command('drop')}` to leave them there")
            raise (S3Unavailable if is_s3(p.folder) else CDCError)(message)

    def _undo(self, conn, p: state.Pipeline, forget: bool = True) -> bool:
        """Take back what was prepared in the source and `forget` the pipeline. The Iceberg tables
        stay, as ordinary ones. False if files of an unfinished copy are left, because S3 is away or they can't be deleted."""
        with state.setup_lock(workspaces.project(self.settings).warehouse):
            self.source.undo(self.settings, conn, p)
        clean = iceberg.clear_staging(self.settings, p.tables, saved_folder(self.settings, p.folder), p.state != "replicating",
                                      p.mark)
        for t in p.tables:
            iceberg.release(self.settings, t)
        (state.delete if forget else state.clear_running)(self.settings.warehouse)
        return clean

    def _same_columns(self, conn, table: str, columns: list) -> None:
        """Stop if the source table no longer has these columns."""
        now = self.source.describe_table(conn, self.settings.schema, table).columns
        if [tuple(c) for c in now] != [tuple(c) for c in columns]:
            raise NeedsNewCopy(f"Table {table} no longer exists" if not now else
                               f"The columns of {table} changed: {describe_change(columns, now)}", self._start_over())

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
        with _explained(self.settings.warehouse), state.lock(warehouse, wait_s=10):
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
            with _explained(s.warehouse, self._room_advice):
                self._repair_move()
                return self._run(self._pipeline(), kind, name, until, deadline)
        except NotReady:
            raise
        except Exception as e:
            p = state.load(s.warehouse)
            if p is None or p.state != "replicating":
                raise
            p.last_error = self._saved_error(e)
            try:
                state.save(s.warehouse, p)
            except sqlite3.Error as not_saved:        # such as on a full disk. The error itself is the one to show
                self.logger.warning("could not save why the run failed: %s", not_saved)
            raise

    def _room_advice(self) -> str:
        """What to do if a run has too little room."""
        p = state.load(self.settings.warehouse)
        kept = f", or keep them for a shorter time with `{self.command('set')} --retention`" if p and p.retention_s else ""
        return (f"Replaced files are deleted when they are older than {duration_label(p.retention_s) if p else 'the retention'}. Free some space{kept}. "
                "Replication then goes on where it ended")

    def _saved_error(self, e: BaseException) -> dict:
        """An error for state.Pipeline.last_error, without the password."""
        text = {"message": str(e) or type(e).__name__} | ({"reason": e.reason} if isinstance(e, NeedsNewCopy) else {})
        known = {"at": time.time()} | ({"no_room": True} if isinstance(e, DiskFull) else {})
        return known | {name: redact(value, self.settings.dsn, self.settings.kind) for name, value in text.items()}

    def note_broken(self, error: LogBroken, checked: state.Pipeline) -> None:
        """Save that the log can't be continued, found by someone else than a run, so that status() shows it. Not if the tables
        were copied again since the plan `checked` was loaded."""
        with state.lock(self.settings.warehouse, 2):
            p = self._pipeline()
            if p.created_at != checked.created_at:
                return
            p.last_error = self._saved_error(self._broken(error))
            state.save(self.settings.warehouse, p)

    def _run(self, p: state.Pipeline, kind: str, name: str, until: int | None = None, deadline: float | None = None) -> dict:
        """Read the log in rounds until position `until`, by default the one it has now, applying each round."""
        s, start = self.settings, time.perf_counter()
        with ExitStack() as held, self.source.connect(s) as conn:
            self._check_source(conn, p)
            try:
                applied = {t: iceberg.position(s, t) for t in p.tables}
            except iceberg.Released as e:
                raise NeedsNewCopy(str(e), self._start_over()) from None
            self._make_room(p, applied)                      # only now: the tables are still ours
            held.enter_context(self.source.collecting(s, p))         # only now: without room it would only wait for some
            recover(s, p.tables, applied)
            before = self.source.unlogged(s, conn, p)[0] if p.cascades else []
            now, captured_at = self.source.current_position(conn)
            up_to_now = until is None
            until = now if up_to_now else until
            # After `now`, so that it knows all that the log up to there was written with. One that was removed since `before` may have
            # acted after `now`, so the next run still needs it.
            rules = self._look_for_unlogged(conn, p)[0]
            rules += [r for r in before if r not in rules]
            if (ahead := max(*applied.values(), p.position if up_to_now else 0)) > until:
                raise NeedsNewCopy(f"The copy is at log position {self.source.position_text(ahead)}, after {LABELS[s.kind]}'s own "
                                   f"({self.source.position_text(until)}), so this isn't the server it was made from, or its log was "
                                   "reset", self._start_over())
            recorder = Recorder(s, kind, name, captured_at, until)
            done, copied = {}, {}
            transactions = self._apply_until(conn, p, until, applied, recorder, done, deadline)
            if up_to_now and (due := out_of_date.due(p, time.time())):
                more, copied, rules = self._copy_again(conn, p, due, applied, recorder, done, rules)
                transactions += more
            if up_to_now:
                p.cascades = rules                       # older ones no longer matter
            seconds = round(time.perf_counter() - start, 3)
            snapshot = recorder.finish(p.tables, seconds, transactions)
            self._clean_up(p, list(done))
            held = self.source.status(s, conn, p).held_bytes or 0
        p.last_run = {"at": time.time(), "seconds": seconds, "transactions": transactions, "tables": done, "copied": copied,
                      "held_bytes": held, "snapshot_id": snapshot.id if snapshot else None}
        p.last_error = None
        state.save(s.warehouse, p)
        if held > HELD_WARNING:
            self.logger.warning("%s is holding %.1f GB of its log for this replication", LABELS[s.kind], held / (1 << 30))
        return p.last_run

    def _apply_until(self, conn, p: state.Pipeline, until: int, applied: dict[str, int], recorder: Recorder, done: dict[str, dict],
                     deadline: float | None) -> int:
        """Apply the log up to position `until`, round by round. Returns the number of transactions."""
        transactions, readable = 0, p.position
        while readable < until:                          # more than once only if the log is still being saved here
            readable = self._readable(p, until, deadline)
            while (batch := self._read_batch(conn, p, applied, readable)).end_lsn is not None:
                self._mark(p, batch.out_of_date)
                self._apply_batch(p, batch, applied, recorder, done)
                transactions += batch.transactions
                self._confirm(conn, p, batch.end_lsn)
                if deadline is not None and time.monotonic() > deadline and p.position < until:
                    raise NotReady("there are too many changes to apply in that time; the copy is catching up")
            # Everything up to here is applied, or belongs to other tables: let that part go too.
            self._confirm(conn, p, max(p.position, readable))
            if deadline is not None and time.monotonic() > deadline and readable < until:
                raise NotReady("the log isn't saved up to that moment yet; the copy is catching up")
        return transactions

    # ---- changes that aren't in the log

    def _look_for_unlogged(self, conn, p: state.Pipeline) -> tuple[list[dict], dict[str, str]]:
        """Note in the plan what can change rows without being logged. What was there before stays until the log of that time is applied.
        Returns what there is now, and the tables that may be out of date because of something new."""
        rules, missed = self.source.unlogged(self.settings, conn, p)
        if new := [r for r in rules if r not in p.cascades]:
            p.cascades = p.cascades + new
            if not self._mark(p, {t: (why, time.time()) for t, why in missed.items()}):
                state.save(self.settings.warehouse, p)       # whoever saves the log follows it from there
        return rules, missed

    def _mark(self, p: state.Pipeline, tables: dict[str, tuple[str, float]]) -> bool:
        """Note that these copies may be out of date, before anything else is done with what was read. Was that saved?"""
        if new := out_of_date.mark(p, tables):
            state.save(self.settings.warehouse, p)
            self.logger.info("may be out of date: %s", ", ".join(new))
        return bool(new)

    def _copy_again(self, conn, p: state.Pipeline, tables: list[str], applied: dict[str, int], recorder: Recorder,
                    done: dict[str, dict], rules: list[dict]) -> tuple[int, dict[str, dict], list[dict]]:
        """Copy these tables again, all at one moment, and bring the others to it too. Returns (transactions applied, {table: what was
        done}, what can change rows without being logged now). A failure is noted, and tried again later: until then, the rest goes on."""
        s, root, began, transactions = self.settings, saved_folder(self.settings, p.folder), time.perf_counter(), 0
        copied = {}
        for t in tables:
            self.logger.warning("%s may be out of date since %s: %s. Copying it again", t, local_time(p.out_of_date[t]["since"]),
                                p.out_of_date[t]["why"])
        try:
            iceberg.check_room_to_copy(s, tables, root)
            with self.source.new_snapshot(s, conn, p, tables) as (position, captured_at, con):
                iceberg.write_snapshots(s, tables, root, con, iceberg.target_bytes(s, tables[0]))
            for t in tables:                              # an ALTER TABLE meanwhile
                self._same_columns(conn, t, p.columns[t])
            found, missed = self._look_for_unlogged(conn, p)
            rules = rules + [r for r in found if r not in rules]        # one that was removed meanwhile may have acted after `position`
            # First the log up to that moment, for the change log. The new rows then replace what it made of an outdated copy.
            transactions = self._apply_until(conn, p, position, applied, recorder, done, None)
            recorder.moved_on(captured_at, position)
            for t in tables:
                rows = iceberg.replace_rows(s, t, root, position, recorder.copying(t))
                applied[t] = position
                recorder.copied(t)
                p.copied_at[t] = time.time()
                if t not in missed:
                    del p.out_of_date[t]
                state.save(s.warehouse, p)
                copied[t] = {"rows": rows, "seconds": round(time.perf_counter() - began, 3)}
        except Exception as e:
            why = redact(str(e) or type(e).__name__, s.dsn, s.kind)
            left = [t for t in tables if t not in copied and t in p.out_of_date]
            out_of_date.failed(p, left, why, time.time())
            state.save(s.warehouse, p)
            if isinstance(e, (CDCError, LogWaits, ConnectionError, *self.source.CONNECTION_ERRORS)) or s3.explain(e):
                raise                                     # not only about these tables
            self.logger.warning("Copying %s again failed: %s. Will retry in %s", ", ".join(left), why.rstrip("."),
                                duration_label(out_of_date.RETRY_S))
        finally:
            iceberg.clear_staging(s, tables, root, unfinished=False)
        return transactions, copied, rules

    def _confirm(self, conn, p: state.Pipeline, position: int) -> None:
        """Everything before `position` is applied: note it here, and only then let the source, or us, delete that part of the log. In
        this order a crash can't leave the source ahead of us, so if it is, another copy of this folder has read on."""
        p.position = position
        state.save(self.settings.warehouse, p)
        self.source.confirm(self.settings, conn, p, position)

    def _broken(self, error: LogBroken) -> CDCError:
        """Why replication can't go on, with what to do about it."""
        if isinstance(error, ReadElsewhere):
            return UsedElsewhere(f"{error}. Use the newest copy of the project, on one computer only. If it no longer exists, run "
                                 f"`{self.command('drop')} --force`, then `{self.command('init')} ... --replace`.")
        return NeedsNewCopy(str(error), self._start_over())

    def _check_source(self, conn, p: state.Pipeline) -> None:
        """Stop with the reason if changes were lost or the tables are no longer the ones copied."""
        schema = self.settings.schema
        try:
            self.source.check_log(self.settings, conn, p)
            for t in p.tables:
                self._same_columns(conn, t, p.columns[t])
                self.source.check_table(conn, schema, p, t)
        except LogBroken as e:
            raise self._broken(e) from None

    def _readable(self, p: state.Pipeline, until: int, deadline: float | None = None) -> int:
        """Up to where the log can be read now: `until`, or before it if saving it here takes long. NotReady if there is nothing to
        read by `deadline`."""
        try:
            return self.source.readable(self.settings, p, until, deadline)
        except LogWaits as e:
            if deadline is None or time.monotonic() <= deadline:
                raise
            raise NotReady(f"{e}") from None
        except LogBroken as e:
            raise self._broken(e) from None

    def _read_batch(self, conn, p: state.Pipeline, applied: dict[str, int], until: int) -> Batch:
        """The next round of whole transactions. Its end_lsn is None when there are no more."""
        batch = Batch(self.settings.schema, p.columns, p.keys, applied)
        try:
            for lsn, message, raw in self.source.read_round(self.settings, conn, p, until):
                batch.add(message, lsn, raw)
        except SchemaChanged as e:
            raise NeedsNewCopy(str(e), self._start_over()) from None
        except LogBroken as e:
            raise self._broken(e) from None
        return batch

    def _apply_batch(self, p: state.Pipeline, batch: Batch, applied: dict[str, int], recorder: Recorder,
                     done: dict[str, dict]) -> None:
        """Commit one round to each table and record it. Updates `applied`, and the totals in `done`."""
        for table, changes in batch.tables.items():
            path = recorder.change_file(table, batch.end_lsn)
            result = iceberg.apply(self.settings, table, changes, p.columns[table], p.types[table], p.keys[table],
                                   batch.end_lsn, recorder.snapshot.id, path, table in p.out_of_date)
            recorder.applied(table, path, batch.end_lsn)
            applied[table] = batch.end_lsn
            totals = done.setdefault(table, dict.fromkeys(RESULT_COUNTS, 0))
            for name in RESULT_COUNTS:
                totals[name] += result[name]
            self.logger.info("%s: %s", table, result)

    def _make_room(self, p: state.Pipeline, applied: dict[str, int]) -> None:
        """Before anything is read or written: delete what the settings no longer keep. Without this, a full disk would stay full, as
        every run would fail before its _clean_up(). Tables in S3 take no room here. What needs no room itself comes first, and where
        there is too little for one table, the others can still make some."""
        s, folder, steps, full = self.settings, saved_folder(self.settings, p.folder), [lambda: self._forget_old_changes(p)], None
        # Either can need more than what is free, although that may not look short.
        failed = (p.last_error or {}).get("no_room", False) or any(mark["failed_at"] for mark in p.out_of_date.values())
        if not is_s3(folder) and not state.being_read(s.warehouse):
            if failed or disk_space.short(folder):
                steps = [partial(iceberg.remove_leftovers, s, t) for t in p.tables] + steps
            steps += [partial(iceberg.tidy, s, t, p.retention_s) for t in p.tables]
        # What a killed run can leave, apart from a table's own folders. Staged files are on this computer for tables in S3 too.
        left = [partial(iceberg.clear_staging, s, p.tables, folder, unfinished=False), partial(delete_unapplied, s, p.tables, applied)]
        for step in left + steps:
            try:
                step()
            except Exception as e:
                if disk_space.explain(e, s.warehouse) is None:
                    raise
                full = full or e
        if full:
            raise full

    def _clean_up(self, p: state.Pipeline, changed: list[str]) -> None:
        """Remove past versions, snapshot records and change-log files older than the settings allow."""
        if not state.being_read(self.settings.warehouse):       # then the next run does it
            for table in p.tables:
                iceberg.tidy(self.settings, table, p.retention_s)
        self._forget_old_changes(p)
        for table in changed:
            try:
                change_log.merge_small_files(self.settings, table)
            except Exception as e:                    # a later run does it: everything is applied already
                if disk_space.explain(e, self.settings.warehouse) is None:
                    raise
                self.logger.warning("There is no room to merge the change-log files of %s now. A later run does it", table)

    def _forget_old_changes(self, p: state.Pipeline) -> None:
        """Delete the change log and the snapshot records that are older than the settings allow."""
        oldest = time.time() - p.history_s
        change_log.delete_before(self.settings, oldest)
        history.delete_snapshots_before(self.settings.warehouse, oldest)
        history.forget_copied_again(self.settings.warehouse, oldest)

    def pending(self, limit: int = 200) -> list[tuple[str, LoggedChange]]:
        """(table, change) for changes waiting in the source's log, oldest first, without applying them."""
        self._pipeline()                                  # not set up: say so before taking the lock
        with (_explained(self.settings.warehouse), state.lock(self.settings.warehouse, wait_s=10), self.source.collecting(self.settings, p := self._pipeline()),
              self.source.connect(self.settings) as conn):
            until = self._readable(p, self.source.current_position(conn)[0])
            applied = {t: iceberg.position(self.settings, t) for t in p.tables}
            batch = Batch(self.settings.schema, p.columns, p.keys, applied)
            try:
                for lsn, message, raw in self.source.read_round(self.settings, conn, p, until, limit):
                    batch.add(message, lsn, raw)
                    if sum(t.changes for t in batch.tables.values()) >= limit:
                        break
                # A reading that stops early hasn't checked it
                self.source.check_log(self.settings, conn, p)
            except SchemaChanged as e:
                raise NeedsNewCopy(str(e), self._start_over()) from None
            except LogBroken as e:
                raise self._broken(e) from None
        found = [(table, change) for table, b in batch.tables.items() for change in b.log]
        return sorted(found, key=lambda item: (item[1].entry.commit_lsn, item[1].entry.number))

    # ---- schedule

    def configure(self, every_s: float | None = None, retention_s: float | None = None,
                  history_s: float | None = None, log_limit: int | None = None, copy_again_s: float | None = None,
                  watch_sessions_s: float | None = None) -> state.Pipeline:
        """Change the schedule, how long history is kept, `log_limit`, `copy_again_s` or `watch_sessions_s` (see init); None leaves a
        setting as it is. A running start(), in any process, picks the new schedule up within a second or two."""
        self._check_options(log_limit, copy_again_s, watch_sessions_s)
        with _explained(self.settings.warehouse), state.lock(self.settings.warehouse, wait_s=10):
            self._repair_move()
            p = self._pipeline()
            p.every_s = p.every_s if every_s is None else every_s
            p.retention_s = p.retention_s if retention_s is None else retention_s
            p.history_s = p.history_s if history_s is None else history_s
            p.log_limit = log_limit or p.log_limit
            p.copy_again_s = p.copy_again_s if copy_again_s is None else copy_again_s
            p.watch_sessions_s = watch_sessions_s or p.watch_sessions_s
            check_schedule(p.every_s, p.retention_s, p.history_s)
            for table in p.tables:
                iceberg.set_kept_metadata(self.settings, table, metadata_to_keep(p.every_s, p.retention_s))
            state.save(self.settings.warehouse, p)
        return p

    def _check_options(self, log_limit: int | None, copy_again_s: float | None, watch_sessions_s: float | None = None) -> None:
        """Refuse options where they mean nothing."""
        if copy_again_s is not None and self.source.LOGS_ALL_CHANGES:
            raise CDCError(f"Tables replicated from {LABELS[self.settings.kind]} never have to be copied again")
        if copy_again_s is not None and not 0 <= copy_again_s < math.inf:          # also refuses nan
            raise CDCError("The time between two new copies must be a number that isn't negative")
        if log_limit is not None and not self.source.SAVES_LOG:
            raise CDCError(f"The limit for the saved log isn't for {LABELS[self.settings.kind]}, which keeps its log itself")
        if log_limit is not None and log_limit <= 0:
            raise CDCError("The limit for the saved log must be above 0")
        if watch_sessions_s is not None and not self.source.CAN_HIDE_CHANGES:
            raise CDCError(f"In {LABELS[self.settings.kind]}, a session can't hide its changes from the log")
        if watch_sessions_s is not None and not 1 <= watch_sessions_s < math.inf:
            raise CDCError("The time between two looks at MySQL's sessions must be at least 1 second")

    # ---- moving to another folder

    def move(self, folder: str, every_s: float | None = None, delete_old: bool = False, on_progress=None) -> move_record.Move:
        """Move the tables to another folder, on this computer or "s3://bucket/folder", and go on from the same log position.
        The replication can keep running; it waits for a moment at the end.

        Rows of earlier snapshots stay behind; with `delete_old` they are deleted with the other old files. `every_s` is
        kept, or becomes the default of the new place if that is another kind (DESTINATIONS). `on_progress` is called
        after each file, with what is returned at the end. After an error everything is as it was."""
        from . import move

        with _explained(self.settings.warehouse):
            moved = move.move(self.settings, folder, every_s, delete_old, on_progress)
        self._clean_s3(folder)
        return moved

    def move_preview(self, folder: str, every_s: float | None = None):
        """What move() would copy: source, folder, every_s, files, bytes. An error if it can't be moved there."""
        from . import move

        with _explained(self.settings.warehouse):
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
                                    f"run `{self.command('drop')} --force`.")

    def _read_elsewhere(self, conn, log: LogStatus | None = None) -> bool:
        """Has another copy of this folder read on? The plan is loaded after the source was asked: a run that goes on
        meanwhile saves its position before it confirms it, so it can't be taken for another copy."""
        p = state.load(self.settings.warehouse)
        if p is None:
            return False
        log = log or self.source.status(self.settings, conn, p)
        now = state.load(self.settings.warehouse)
        return now is not None and now.is_behind(log.confirmed)

    # ---- the schedule's loop

    def start(self, on_run=None) -> None:
        """Run every `every_s` seconds until stop() is called (from another thread or a signal handler) or
        another process calls background.stop(). A lost connection to the source or S3, and a full disk, are
        retried at the next interval; any other error ends it. `on_run` is called with each result, or with the error that will be retried.

        A log that has to be saved here is saved all the time. If applying fails with an error that a retry doesn't solve, saving
        goes on until stop(), so that nothing is lost meanwhile; the error is raised after that.

        If it ends in any other way than by stop(), background.stop() or an error, state.interrupted() says so afterwards."""
        warehouse = self.settings.warehouse
        state.refuse_newer(self._pipeline())              # before taking the lock: background.start takes that for a start that worked
        self._stop.clear()
        self._by_system = False
        earlier = state.last_stop_request(warehouse)      # meant for a run before this one
        with state.runner(warehouse):
            # It may have been removed before we had the lock. A newer plan is refused before anything is noted here: a replication that
            # was interrupted would no longer be found.
            state.refuse_newer(self._pipeline())
            state.forget_stop_request(warehouse, earlier)
            state.mark_running(warehouse)
            try:
                error = self._repeat(on_run)
                while not self._ends():                   # the request was withdrawn while this was ending: background.withdraw_stop
                    self.logger.info("the stop was withdrawn")
                    error = self._repeat(on_run)
                if error:
                    raise error
            finally:
                if not self._by_system or state.stop_requested(warehouse):
                    state.clear_running(warehouse)
        self.logger.info("CDC stopped")

    def _ends(self) -> bool:
        """Look for the last time whether start() has to end. If so, the note that it runs is cleared in the same moment."""
        warehouse = self.settings.warehouse
        with state.deciding(warehouse):
            if not self._stopping():
                return False
            if not self._by_system or state.stop_requested(warehouse):
                state.clear_running(warehouse)
            return True

    @contextmanager
    def _saving(self, on_run):
        """collecting(), for as long as start() runs. It begins with state.lock held, because removing the replication and setting it up
        anew need that too: else the log could be saved for the tables of the old plan, and what is missing would go unnoticed."""
        with ExitStack() as until_the_end:
            saving = None
            while not self._stopping():
                try:
                    with state.lock(self.settings.warehouse, 2):
                        saving = until_the_end.enter_context(self.source.collecting(self.settings, self._pipeline(), RUNNER_WAIT_S))
                    break
                except state.Busy as e:                   # that process saves the log meanwhile
                    self.logger.warning("%s", e)
                    if on_run:
                        on_run(e)
                    self._stop.wait(BUSY_RETRY_S)
            yield saving

    def _repeat(self, on_run) -> Exception | None:
        """start(), with the lock, until it is asked to stop. Returns the error for which only the log was saved until then, if any."""
        warehouse, name = self.settings.warehouse, LABELS[self.settings.kind]
        with self._saving(on_run) as saving:
            self.logger.info("CDC started")
            self._told = set()
            while not self._stopping():
                began, wait_s = time.monotonic(), None
                try:
                    result = self.run_once()
                except (*self.source.CONNECTION_ERRORS, ConnectionError) as e:
                    self.logger.warning("can't reach %s, will retry: %s", name, type(e).__name__)
                    result = e
                except LogWaits as e:
                    self.logger.warning("%s. Will retry", e)
                    result = e
                except (S3Unavailable, DiskFull) as e:
                    self.logger.warning("%s. Will retry; until then %s", e, "the changes are kept on this computer" if saving
                                        else f"{name} keeps its log")
                    result = e
                except state.Busy as e:                   # a manual snapshot, or maintenance --apply
                    self.logger.warning("%s", e)
                    result, wait_s = e, BUSY_RETRY_S
                except Exception as e:
                    if saving is None or not saving.alive or state.load(warehouse) is None:
                        raise
                    if self._only_save(saving, e):
                        return e
                    raise
                if on_run:
                    on_run(result)
                self._wait_for_next(began, wait_s, saving)

    def _only_save(self, saving, error: Exception) -> bool:
        """After applying failed: go on saving the source's log here until stop() (True), or until that fails too (False)."""
        self.logger.error("Applying changes stopped: %s\nNew changes are still saved on this computer. When the problem is solved, stop "
                          "this and start it again.", redact(str(error) or type(error).__name__, self.settings.dsn, self.settings.kind))
        while saving.alive:
            if self._stopping():
                return True
            self._tell_warnings()
            self._stop.wait(POLL_S)
        return False

    def _warnings(self, p: state.Pipeline | None) -> dict[str, str]:
        """What the user should know about the source's log and the copies."""
        found = self.source.warnings(self.settings)
        if p and p.out_of_date:
            found |= out_of_date.warnings(p, time.time(), state.locked(self.settings.warehouse))
        return found

    def _tell_warnings(self) -> None:
        """Log what the user should know: once, and again if it comes back."""
        found = self._warnings(state.load(self.settings.warehouse))
        for kind in found.keys() - self._told:
            self.logger.warning("%s", found[kind])
        self._told = set(found)

    def _stopping(self) -> bool:
        """Has this process or another one asked start() to end?"""
        return self._stop.is_set() or state.stop_requested(self.settings.warehouse)

    def _wait_for_next(self, began: float, wait_s: float | None, saving) -> None:
        """Wait until the next capture is due, counted from `began`, but at least TURN_S. Follows changes to the schedule. An
        error if the log is no longer saved here (`saving`), with nothing left to apply."""
        turn_ends = time.monotonic() + TURN_S
        while not self._stopping():
            self._tell_warnings()
            if saving and saving.error:
                raise CDCError(f"{saving.error}. {self._start_over() if self.source.status(self.settings, None, self._pipeline()).lost else ''}".strip())
            p = state.load(self.settings.warehouse)
            every_s = wait_s if wait_s is not None or p is None else p.every_s
            remaining = max(began + (every_s or 0), turn_ends) - time.monotonic()
            if remaining <= 0:
                return
            self._stop.wait(min(remaining, POLL_S))

    def stop(self, by_system: bool = False) -> None:
        """End start() after the current run. `by_system`: nobody decided it, the computer is probably shutting down."""
        self._by_system = by_system
        self._stop.set()

    # ---- status and removal

    def _pipeline(self) -> state.Pipeline:
        """The saved pipeline, or an error if there is none that finished its first snapshot."""
        p = state.load(self.settings.warehouse)
        if p and p.state != "replicating" and p.needs_new_copy:
            raise NeedsNewCopy(p.needs_new_copy, self._start_over())
        if p is None or p.state != "replicating":
            raise CDCError(f"CDC is not set up here. Run `{self.command('init')} TABLE ...` first.")
        return p

    def status(self, look_in_tables: bool = True) -> dict:
        """Tables, positions, the last run, and how much log the source is holding for this pipeline. Each table's own
        position is in its files, which can be in S3: without `look_in_tables` it is left empty."""
        if (p := state.load(self.settings.warehouse)) and p.state != "replicating":
            self.check_newest()                       # the better reason why there is nothing to show
        p = self._pipeline()
        with self.source.connect(self.settings) as conn:
            log = self.source.status(self.settings, conn, p)
            elsewhere = self._read_elsewhere(conn, log)
            now, _ = self.source.current_position(conn)
            behind = self.source.behind(conn, p, now)
        text = self.source.position_text
        return {"name": self.name, "slot": p.slot, "publication": p.publication, "ready_made": p.ready_made, "format": p.format, "destination": p.destination,
                "folder": p.folder or str(self.settings.warehouse),
                "every_s": p.every_s, "retention_s": p.retention_s, "history_s": p.history_s, "copy_again_s": p.copy_again_s,
                "watch_sessions_s": p.watch_sessions_s,
                "out_of_date": sorted(p.out_of_date),
                "server_position": text(now), "position": text(p.position), "behind_bytes": behind,
                "slot_state": log.state, "why_lost": log.why_lost, "read_elsewhere": elsewhere,
                "held_bytes": log.held_bytes or 0, "saved_bytes": log.saved_bytes, "limit_bytes": log.limit_bytes,
                "warnings": list(self._warnings(p).values()), "log_warnings": list(self.source.warnings(self.settings).values()), "last_run": p.last_run,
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
        except iceberg.Released:
            return "unknown (it has to be copied again)"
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
    if not (0 < every_s < math.inf and 0 <= retention_s < math.inf and 0 <= history_s < math.inf):          # also refuses nan
        raise CDCError("The interval must be above 0, and the times to keep history can't be negative")


def metadata_to_keep(every_s: float, retention_s: float) -> int:
    """How many metadata files a table needs, so queries that opened an older one keep working."""
    return int(retention_s / every_s) + 20

