"""The `pg2lake cdc ...` commands: one function per action, called through run()."""

import logging
import signal
import sys
import time

from .. import sources
from ..cdc import CDC, change_log, history, move_record, replications
from ..connection import workspaces
from ..connection.config import Settings
from ..doctor.health import parse_duration
from ..formatting import counted, duration_label, human, local_time
from ..sources import logs

WITH_TABLES = ("check", "init", "changes")       # the actions that take table names
TELL_EVERY_S = 2                                 # while a move copies files


def run(settings: Settings, args) -> None:
    """Run the action the user typed."""
    if args.tables and args.action not in WITH_TABLES:
        raise ValueError(f"`cdc {args.action}` takes no table names: it works on every replicated table")
    if args.action == "status" and not args.replication and len(replications.active(settings)) > 1:
        args.action = "list"
    ACTIONS[args.action](settings if args.action in ("check", "list") else _chosen(settings, args), args)


def _chosen(settings: Settings, args) -> Settings:
    """The workspace of the replication to work on: the one named, or the only one there is."""
    if args.action == "init":
        return workspaces.workspace(settings, args.replication or workspaces.MAIN)
    found = (replications.with_history if args.action in ("history", "changes") else replications.active)(settings)
    if args.replication:
        if args.replication not in found:
            raise ValueError(f"There is no replication called {args.replication}"
                             + (f". There is: {', '.join(found)}" if found else ""))
        return found[args.replication]
    if len(found) > 1:
        raise ValueError(f"There are several replications: {', '.join(found)}. Say which one with --replication NAME")
    return next(iter(found.values()), workspaces.workspace(settings, workspaces.MAIN))


def _list(settings: Settings, args) -> None:
    """Every replication, one line each. Exit code 1 if one has lost its log or another copy of the project uses it."""
    found, problem = replications.listing(settings)
    if not found:
        print("No replications yet. Set one up with `pg2lake cdc init TABLE ...`.")
        return
    rows = [("name", "status", "last run", "log held", "every", "tables", "in")] + [
        (r.name, r.status, local_time(r.last_run) if r.last_run else "—", "—" if r.held_bytes is None else human(r.held_bytes),
         duration_label(r.every_s), ", ".join(r.tables), r.folder) for r in found]
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]) - 1)]
    for row in rows:
        print("  ".join([*(cell.ljust(width) for cell, width in zip(row, widths)), row[-1]]))
    for r in found:
        if r.error:
            print(f"✗ {r.name}: {r.error}")
    if problem:
        print(f"✗ Postgres can't be asked: {problem}")
    if any(r.status in (replications.LOST, replications.ELSEWHERE) for r in found):
        sys.exit(1)


def _check(settings: Settings, args) -> None:
    """Is Postgres ready? Exit code 1 if not."""
    checks = CDC(settings).check(args.tables or sources.list_tables(settings))
    for check in checks:
        print(f"{'✓' if check.ok else '✗'} {check.name}: {check.detail}")
        if check.warning:
            print(f"  ⚠ {check.warning}")
    if not all(check.ok for check in checks):
        sys.exit(1)


def _init(settings: Settings, args) -> None:
    """Create the slot and take the first snapshot."""
    cdc = CDC(settings)
    schedule = {name: seconds for name, seconds in _schedule(args).items() if seconds is not None}
    rows = cdc.init(args.tables, format=args.format, destination=args.destination, folder=args.folder,
                    target_file_size=args.target_file_size, replace=args.replace, **schedule)
    for table, count in rows.items():
        print(f"✓ {table}: {count:,} rows in the first snapshot")
    which = "" if cdc.name == workspaces.MAIN else f" --replication {cdc.name}"
    print(f"Created a publication and a replication slot in Postgres ({cdc.status()['slot']}).\n"
          f"Postgres now keeps its WAL until pg2lake reads it: run `pg2lake cdc run{which}` regularly, "
          f"or `pg2lake cdc drop{which}` when you no longer need it.")


def _run(settings: Settings, args) -> None:
    """Take scheduled snapshots until interrupted, or one with --once."""
    logging.basicConfig(level=logging.WARNING, format="%(message)s")
    cdc = CDC(settings)
    if args.once:
        _print_run(cdc.run_once())
        return
    for signal_number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signal_number, lambda *_: cdc.stop())
    cdc.start(_print_run)


def _print_run(result: dict | Exception) -> None:
    """One line per changed table, then a summary. Connection errors are already logged."""
    if isinstance(result, Exception):
        return
    for table, done in result["tables"].items():
        print(f"✓ {table}: {counted(done['changes'], 'change')}, {counted(done['files_rewritten'], 'file')} rewritten, "
              f"{human(done['bytes_written'])} written, {human(done['bytes_read'])} read")
    print(f"{'Up to date' if result['tables'] else 'No changes'} after {result['seconds']:.1f} s; "
          f"Postgres holds {human(result['held_bytes'])} of WAL", flush=True)


def _status(settings: Settings, args) -> None:
    """Position, WAL held and the last error. Exit code 1 if the slot is gone or another copy of the project uses it."""
    now = CDC(settings).status()
    print(f"{now['format']} in {now['folder']}, every {now['every_s']:g} s; slot {now['slot']} ({now['slot_state']})")
    print("`cdc run` is running" if now["running"] else "`cdc run` is not running: nothing is applied until it is")
    if now["move"]:
        print(f"moving to {now['move']['folder']}: {_progress(now['move'])}")
    if now["last_error"]:
        print(f"✗ last run failed: {now['last_error']['message']}\n"
              f"  Until a run works, Postgres keeps its log: {human(now['held_bytes'])} so far")
    print(f"at {now['position']}, {human(now['behind_bytes'])} of WAL behind; "
          f"Postgres holds {human(now['held_bytes'])} for this slot")
    for table, position in now["tables"].items():
        print(f"  {table}: last change at {position}")
    if now["read_elsewhere"]:
        print("✗ another copy of this project has gone on with this replication: use that one")
    if now["read_elsewhere"] or now["slot_state"] in ("missing", "lost"):
        sys.exit(1)


def _snapshot(settings: Settings, args) -> None:
    """Take a manual snapshot."""
    snapshot = CDC(settings).snapshot(args.name)
    print(f"✓ snapshot #{snapshot.id} at {local_time(snapshot.captured_at)}: {counted(snapshot.changes, 'new change')}")


def _history(settings: Settings, args) -> None:
    """List snapshots, newest first."""
    for snapshot in history.snapshots(settings.warehouse, args.limit):
        name = f"  {snapshot.name}" if snapshot.name else ""
        print(f"#{snapshot.id}  {local_time(snapshot.captured_at)}  {snapshot.kind:9}  {counted(snapshot.changes, 'change')}  "
              f"at {logs.of(settings).position_text(snapshot.position)}{name}")


def _changes(settings: Settings, args) -> None:
    """List the changes to one table, newest first."""
    if len(args.tables) != 1:
        raise ValueError("`cdc changes` needs one table name")
    for change in change_log.read(settings, args.tables[0], args.snapshot, None, args.key, args.limit):
        print(f"{local_time(change.committed_at)}  {change.operation:8}  key {change.key or '-'}  "
              f"transaction {change.transaction_id}  at {logs.of(settings).position_text(change.lsn)}  snapshot #{change.snapshot_id}")
        if change.operation == "update":
            for column in change.changed_columns:
                print(f"    {column}: {change.before[column]!r} -> {change.after[column]!r}")
        elif change.before or change.after:
            print(f"    {change.after or change.before}")


def _set(settings: Settings, args) -> None:
    """Change the schedule or how long history is kept."""
    schedule = _schedule(args)
    if all(seconds is None for seconds in schedule.values()):
        raise ValueError("Say what to change: --every, --retention or --history")
    saved = CDC(settings).configure(**schedule)
    print(f"✓ a snapshot every {duration_label(saved.every_s)}; past data kept for "
          f"{duration_label(saved.retention_s)}; change log kept for {duration_label(saved.history_s)}")


def _move(settings: Settings, args) -> None:
    """Move the tables to another folder. Ctrl+C cancels it, and leaves everything as it was."""
    cdc, every_s = CDC(settings), _schedule(args)["every_s"]
    if args.dry_run:
        plan = cdc.move_preview(args.folder, every_s)
        print(f"From {plan.source} to {plan.folder}: {counted(plan.files, 'file')}, {human(plan.bytes)}; then a snapshot every "
              f"{duration_label(plan.every_s)}\nRows of earlier snapshots don't move. Nothing was changed.")
        return
    signal.signal(signal.SIGTERM, lambda *_: move_record.request_cancel(settings.warehouse))
    said = [0.0]

    def tell(m) -> None:
        """How far it is, every few seconds."""
        if time.monotonic() - said[0] > TELL_EVERY_S:
            said[0] = time.monotonic()
            print(f"Copying: {_progress(vars(m))}", flush=True)

    try:
        m = cdc.move(args.folder, every_s, args.delete_old, tell)
    except KeyboardInterrupt:
        raise ValueError("The move was cancelled. The tables stay where they were") from None
    print(f"✓ moved to {m.folder}: {counted(m.files, 'file')}, {human(m.bytes)}; a snapshot every {duration_label(m.every_s)}\n"
          "Replication continues from the same position. Rows of earlier snapshots didn't move.")
    if not m.delete_old:
        print(f"The old files are still in {m.source}. Other tools that read them there need the new address.")
    elif m.leftovers:
        print("The old files couldn't be deleted yet: the next runs try again.")


def _progress(move: dict) -> str:
    """How far a move is."""
    return (f"{move['copied_files']} of {counted(move['files'], 'file')}, {human(move['copied_bytes'])} of "
            f"{human(move['bytes'])}")


def _drop(settings: Settings, args) -> None:
    """Remove the slot and publication; the copies stay."""
    for table in CDC(settings).drop(args.force):
        print(f"✓ {table}: no longer updated; the Iceberg table stays")
    print("Removed the publication and replication slot from Postgres.")


def _schedule(args) -> dict[str, float | None]:
    """The schedule options in seconds; None for those not given."""
    given = {"every_s": args.every, "retention_s": args.retention, "history_s": args.history}
    return {name: None if text is None else parse_duration(text) for name, text in given.items()}


ACTIONS = {"check": _check, "init": _init, "run": _run, "status": _status, "snapshot": _snapshot,
           "history": _history, "changes": _changes, "set": _set, "move": _move, "drop": _drop, "list": _list}
