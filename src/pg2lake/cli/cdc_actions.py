"""The `pg2lake cdc ...` commands: one function per action, called through run()."""

import logging
import shlex
import signal
import sys
import time

from .. import sources
from ..cdc import CDC, change_log, history, move_record, replications, state
from ..connection import workspaces
from ..connection.config import Settings
from ..maintenance.health import parse_duration, parse_size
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
        for warning in r.warnings:
            print(f"⚠ {r.name}: {warning}")
    if problem:
        print(f"✗ {_source(settings)} can't be asked: {problem}")
    if any(r.status in (replications.LOST, replications.ELSEWHERE) for r in found):
        sys.exit(1)


def _source(settings: Settings) -> str:
    """What the kind of database is called."""
    return sources.LABELS[settings.kind]


def _check(settings: Settings, args) -> None:
    """Is the database ready? Exit code 1 if not."""
    cdc, group = CDC(settings), ""
    checks = cdc.check(args.tables or None, args.publication)
    for check in checks:
        if check.group != group:
            group = check.group
            print(group)
        indent = "  " if group else ""
        print(f"{indent}{'–' if check.skipped else '✓' if check.ok else '✗'} {check.name}: {check.detail}")
        if check.warning:
            print(f"{indent}  ⚠ {check.warning}")
    if all(check.ok for check in checks):
        return
    if not any(check.skipped for check in checks):
        _print_setup_sql(cdc, args)
    sys.exit(1)


def _print_setup_sql(cdc: CDC, args) -> None:
    """What an administrator can run to add what is missing, and how to go on after that."""
    statements, publication = cdc.setup_sql(args.tables or None, args.publication)
    if statements:
        print("\nAn administrator can run this, connected to the same database:\n\n" + "\n".join(statements))
    if statements or publication != args.publication:
        # Not repeated here, because an address can contain a password.
        options = " (with the same connection options as now)" if args.url or args.ask_password or args.schema or args.home else ""
        named = [f"--publication={publication}"] if publication else []             # with "=", a name can begin with a dash
        dashed = any(table.startswith("-") for table in args.tables)
        # Older versions of argparse don't read tables that come after both the action and an option.
        rest = [*named, "check", "--", *args.tables] if dashed else ["check", *args.tables, *named]
        print(f"\nThen check again{options}: " + shlex.join(["pg2lake", "cdc", *rest]))


def _init(settings: Settings, args) -> None:
    """Prepare the source and take the first snapshot."""
    cdc = CDC(settings)
    schedule = {name: seconds for name, seconds in _schedule(args).items() if seconds is not None}
    rows = cdc.init(args.tables, format=args.format, destination=args.destination, folder=args.folder,
                    target_file_size=args.target_file_size, replace=args.replace, log_limit=_log_limit(args),
                    copy_again_s=_copy_again(args), watch_sessions_s=_watch_sessions(args), publication=args.publication, **schedule)
    for table, count in rows.items():
        print(f"✓ {table}: {count:,} rows in the first snapshot")
    which = "" if cdc.name == workspaces.MAIN else f" --replication {cdc.name}"
    print("After a restart of this computer, start `cdc run` again, or open `pg2lake ui`, which lists what was interrupted.")
    if logs.of(settings).SAVES_LOG:
        print(f"Now keep `pg2lake cdc run{which}` running. While it runs, every change is saved on this computer at once and applied "
              f"every {duration_label(cdc.status()['every_s'])}.\n{_source(settings)} deletes its own log after a time, applied or not: "
              "changes that are deleted while nothing runs here are lost.")
        return
    now = cdc.status()
    made = f"a replication slot in Postgres, for the publication {now['publication']}" if now["ready_made"] else (
        "a publication and a replication slot in Postgres")
    print(f"Created {made} ({now['slot']}).\n"
          f"Postgres now keeps its WAL until pg2lake reads it: run `pg2lake cdc run{which}` regularly, "
          f"or `pg2lake cdc drop{which}` when you no longer need it.")


def _run(settings: Settings, args) -> None:
    """Take scheduled snapshots until interrupted, or one with --once."""
    logging.basicConfig(level=logging.WARNING, format="%(message)s")
    cdc = CDC(settings)
    if args.once:
        _print_run(cdc.run_once())
        return
    signal.signal(signal.SIGINT, lambda *_: cdc.stop())
    signal.signal(signal.SIGTERM, lambda *_: cdc.stop(by_system=True))         # what a computer sends when it shuts down
    cdc.start(_print_run)


def _print_run(result: dict | Exception) -> None:
    """One line per changed table, then a summary. Connection errors are already logged."""
    if isinstance(result, Exception):
        return
    for table, new in result["copied"].items():
        print(f"✓ {table}: copied again as a whole, {counted(new['rows'], 'row')} after {new['seconds']:.1f} s")
    for table, done in result["tables"].items():
        print(f"✓ {table}: {counted(done['changes'], 'change')}, {counted(done['files_rewritten'], 'file')} rewritten, "
              f"{human(done['bytes_written'])} written, {human(done['bytes_read'])} read")
    held = f"; Postgres holds {human(result['held_bytes'])} of WAL" if result["held_bytes"] else ""
    print(f"{'Up to date' if result['tables'] or result['copied'] else 'No changes'} after {result['seconds']:.1f} s{held}", flush=True)


def _status(settings: Settings, args) -> None:
    """Position, log kept, warnings and the last error. Exit code 1 if changes were lost or another copy of the project uses it."""
    now = CDC(settings).status()
    print(f"{now['format']} in {now['folder']}, every {now['every_s']:g} s" + (
        f"; slot {now['slot']} ({now['slot_state']})" if now["slot"] else ""))
    saves, name = now["limit_bytes"] is not None, _source(settings)
    print("`cdc run` is running" if now["running"] else
          f"`cdc run` {'was interrupted' if state.interrupted(settings.warehouse) else 'is not running'}: "
          f"nothing is {'saved or ' if saves else ''}applied until it runs")
    if now["move"]:
        print(f"moving to {now['move']['folder']}: {_progress(now['move'])}")
    if now["last_error"]:
        print(f"✗ last run failed: {now['last_error']['message']}")
        if not saves:
            print(f"  Until a run works, {name} keeps its log: {human(now['held_bytes'])} so far")
    for warning in now["warnings"]:
        print(f"⚠ {warning}")
    print(f"at {now['position']}, {human(now['behind_bytes'])} of {name}'s log behind; " + (
        f"changes saved here take {human(now['saved_bytes'])} of the {human(now['limit_bytes'])} they may" if saves else
        f"{name} holds {human(now['held_bytes'])} for this slot"))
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
        if again := [table for table, now in snapshot.tables.items() if now.copied]:
            name += f"  copied again: {', '.join(again)}"
        print(f"#{snapshot.id}  {local_time(snapshot.captured_at)}  {snapshot.kind:9}  {counted(snapshot.changes, 'change')}  "
              f"at {logs.of(settings).position_text(snapshot.position)}{name}")


def _changes(settings: Settings, args) -> None:
    """List the changes to one table, newest first."""
    if len(args.tables) != 1:
        raise ValueError("`cdc changes` needs one table name")
    for change in change_log.read(settings, args.tables[0], args.snapshot, None, args.key, args.limit):
        transaction = f"transaction {change.transaction_id}  " if change.transaction_id else ""
        print(f"{local_time(change.committed_at)}  {change.operation:8}  key {change.key or '-'}  "
              f"{transaction}at {logs.of(settings).position_text(change.lsn)}  snapshot #{change.snapshot_id}")
        if change.operation == "update" and change.before is None:
            print(f"    earlier values not known -> {change.after}")
        elif change.operation == "update":
            for column in change.changed_columns:
                print(f"    {column}: {change.before[column]!r} -> {change.after[column]!r}")
        elif change.before or change.after:
            print(f"    {change.after or change.before}")


def _set(settings: Settings, args) -> None:
    """Change the schedule or how long history is kept."""
    schedule = _schedule(args)
    if all(value is None for value in (*schedule.values(), args.log_limit, args.copy_again_every, args.watch_sessions_every)):
        raise ValueError("Say what to change: --every, --retention, --history, --log-limit, --copy-again-every or "
                         "--watch-sessions-every")
    saved = CDC(settings).configure(**schedule, log_limit=_log_limit(args), copy_again_s=_copy_again(args),
                                    watch_sessions_s=_watch_sessions(args))
    print(f"✓ a snapshot every {duration_label(saved.every_s)}; past data kept for "
          f"{duration_label(saved.retention_s)}; change log kept for {duration_label(saved.history_s)}"
          + (f"; saved changes may take {human(saved.log_limit)}" if logs.of(settings).SAVES_LOG else "")
          + ("" if logs.of(settings).LOGS_ALL_CHANGES else f"; a table is copied again at most every {duration_label(saved.copy_again_s)}")
          + (f"; looking for sessions without logging every {duration_label(saved.watch_sessions_s)}" if logs.of(settings).CAN_HIDE_CHANGES else ""))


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
    """Leave the source as it was; the copies stay."""
    cdc = CDC(settings)
    left = cdc.undo_sql()
    for table in cdc.drop(args.force):
        print(f"✓ {table}: no longer updated; the Iceberg table stays")
    print("Deleted the changes that were saved on this computer." if logs.of(settings).SAVES_LOG else
          "Removed the replication slot from Postgres." if left else "Removed the publication and replication slot from Postgres.")
    if left:
        print("The publication stays, because pg2lake didn't make it. If no other tool uses it or publishes these tables, an administrator can run, in this order:\n\n"
              + "\n".join(left))


def _log_limit(args) -> int | None:
    """--log-limit in bytes."""
    return None if args.log_limit is None else parse_size(args.log_limit)


def _copy_again(args) -> float | None:
    """--copy-again-every in seconds."""
    return None if args.copy_again_every is None else parse_duration(args.copy_again_every)


def _watch_sessions(args) -> float | None:
    """--watch-sessions-every in seconds."""
    return None if args.watch_sessions_every is None else parse_duration(args.watch_sessions_every)


def _schedule(args) -> dict[str, float | None]:
    """The schedule options in seconds; None for those not given."""
    given = {"every_s": args.every, "retention_s": args.retention, "history_s": args.history}
    return {name: None if text is None else parse_duration(text) for name, text in given.items()}


ACTIONS = {"check": _check, "init": _init, "run": _run, "status": _status, "snapshot": _snapshot,
           "history": _history, "changes": _changes, "set": _set, "move": _move, "drop": _drop, "list": _list}
