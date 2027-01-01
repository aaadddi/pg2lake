"""All replications of a connection: which there are, and how each is doing."""

import time
from dataclasses import dataclass, field

from ..connection import workspaces
from ..connection.config import Settings, redact
from ..sources import logs
from ..sources.changes import LogStatus
from . import history, out_of_date, state

RUNNING, STOPPED, INTERRUPTED = "running", "not running", "interrupted"
UNFINISHED, FAILED, LOST = "first snapshot not finished", "last run failed", "log lost"
ELSEWHERE = "another copy of this project uses it"


@dataclass(frozen=True)
class Replication:
    """One replication, for a list.

    status       RUNNING, STOPPED, INTERRUPTED (it ended with the computer or by a crash, see recovery.py), UNFINISHED, FAILED,
                 LOST: the source no longer has the changes, so it must be set up again,
                 or ELSEWHERE: another copy of this project folder has gone on with it
    last_run     when it last read the log, in seconds since 1970; None if it never did
    error        why the last run failed
    held_bytes   log that is kept for it, on the source or on this computer; None if the source can't be asked
    warnings     what the user should know about the log, and do about it
    """
    name: str
    tables: list[str]
    format: str
    destination: str
    folder: str
    every_s: float
    status: str
    last_run: float | None
    error: str
    held_bytes: int | None
    warnings: list[str] = field(default_factory=list)


def active(settings: Settings) -> dict[str, Settings]:
    """{name: workspace} of those that are set up, also if the first snapshot isn't finished."""
    return {name: s for name, s in workspaces.every(settings).items() if state.load(s.warehouse)}


def with_history(settings: Settings) -> dict[str, Settings]:
    """The active ones, and those that were removed but still have snapshots or changes to look at."""
    return {name: s for name, s in workspaces.every(settings).items()
            if state.load(s.warehouse) or ((s.warehouse / "pg2lake.db").exists()
                                           and (history.snapshots(s.warehouse, 1) or history.change_files(s.warehouse)))}


def tables(settings: Settings) -> list[str]:
    """Every table that at least one replication keeps up to date."""
    return sorted({t for s in active(settings).values() for t in state.load(s.warehouse).tables})


def listing(settings: Settings, silence_s: float | None = None) -> tuple[list[Replication], str]:
    """(every active replication, why the source couldn't be asked about them, or ""). S3 isn't asked. A source that says nothing for
    `silence_s` seconds counts as one that can't be asked."""
    found, source_logs, problem, source = active(settings), {}, "", None
    plans = {name: state.load(s.warehouse) for name, s in found.items()}
    plans = {name: p for name, p in plans.items() if p}                 # one can be removed at this moment
    if plans:
        try:
            source = logs.of(settings)
            with source.connect(settings, silence_s) as conn:
                source_logs = {name: source.status(found[name], conn, p) for name, p in plans.items()}
        except Exception as e:
            problem = redact(str(e), settings.dsn, settings.kind)
    out = []
    for name, p in plans.items():
        log = source_logs.get(name, LogStatus(LogStatus.MISSING, None))
        now = state.load(found[name].warehouse)      # after the source was asked: see CDC._read_elsewhere
        if now and now.is_behind(log.confirmed):
            status = ELSEWHERE
        elif p.state != "replicating":
            status = FAILED if p.needs_new_copy and not state.locked(found[name].warehouse) else UNFINISHED
        elif not problem and log.lost:
            status = LOST
        elif state.interrupted(found[name].warehouse):          # first: an error from while the computer shut down explains nothing
            status = INTERRUPTED
        elif p.last_error:
            status = FAILED
        else:
            status = RUNNING if state.runner_active(found[name].warehouse) else STOPPED
        out.append(Replication(name, p.tables, p.format, p.destination, p.folder or str(found[name].warehouse), p.every_s, status,
                               p.last_run["at"] if p.last_run else None, p.last_error["message"] if p.last_error else "",
                               log.held_bytes if log.saved_bytes is None else log.saved_bytes,
                               [*(source.warnings(found[name]).values() if source else ()),
                                *out_of_date.warnings(p, time.time(), bool(p.out_of_date) and state.locked(found[name].warehouse)).values()]))
    return out, problem
