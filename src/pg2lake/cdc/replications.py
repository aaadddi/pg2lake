"""All replications of a connection: which there are, and how each is doing."""

from dataclasses import dataclass

from ..connection import workspaces
from ..connection.config import Settings, redact
from ..sources import logs
from ..sources.changes import LogStatus
from . import history, state

RUNNING, STOPPED, UNFINISHED, FAILED, LOST = "running", "not running", "first snapshot not finished", "last run failed", "log lost"
ELSEWHERE = "another copy of this project uses it"


@dataclass(frozen=True)
class Replication:
    """One replication, for a list.

    status       RUNNING, STOPPED, UNFINISHED, FAILED, LOST: the source no longer has the changes, so it must be set up again,
                 or ELSEWHERE: another copy of this project folder has gone on with it
    last_run     when it last read the log, in seconds since 1970; None if it never did
    error        why the last run failed
    held_bytes   log the source keeps for it, which it hasn't read; None if the source can't be asked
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


def listing(settings: Settings) -> tuple[list[Replication], str]:
    """(every active replication, why the source couldn't be asked about them, or ""). S3 isn't asked."""
    found, source_logs, problem = active(settings), {}, ""
    plans = {name: state.load(s.warehouse) for name, s in found.items()}
    plans = {name: p for name, p in plans.items() if p}                 # one can be removed at this moment
    if plans:
        try:
            source = logs.of(settings)
            with source.connect(settings) as conn:
                source_logs = {name: source.status(conn, p) for name, p in plans.items()}
        except Exception as e:
            problem = redact(str(e), settings.dsn, settings.kind)
    out = []
    for name, p in plans.items():
        log = source_logs.get(name, LogStatus(LogStatus.MISSING, None))
        now = state.load(found[name].warehouse)      # after the source was asked: see CDC._read_elsewhere
        if now and now.is_behind(log.confirmed):
            status = ELSEWHERE
        elif p.state != "replicating":
            status = UNFINISHED
        elif not problem and log.lost:
            status = LOST
        elif p.last_error:
            status = FAILED
        else:
            status = RUNNING if state.runner_active(found[name].warehouse) else STOPPED
        out.append(Replication(name, p.tables, p.format, p.destination, p.folder or str(found[name].warehouse), p.every_s, status,
                               p.last_run["at"] if p.last_run else None, p.last_error["message"] if p.last_error else "",
                               log.held_bytes))
    return out, problem
