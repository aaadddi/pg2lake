"""Going on with replications that ended without anyone stopping them: the computer restarted, or their process crashed.

Nothing starts by itself, because no password is saved: the user chooses which ones to go on with (ui/views/recovery.py).

  interrupted   which there are. Asks no database, so it needs no password
  paused        those that don't run either, because someone stopped them or an error did
  recover       check that the source still has every change since, then start the schedule again. If changes were lost it
                starts nothing: a new first copy loads the database, so it is for the user to decide. A schedule that goes
                on does copy a table again if a foreign key changed it without a trace in the log (out_of_date.py)
"""

import time
from contextlib import suppress
from dataclasses import dataclass

from ..connection.config import Settings, redact
from ..copies.catalog import is_s3
from ..sources import LABELS, logs
from ..sources.changes import LogBroken, ReadElsewhere
from ..storage import s3
from . import background, move_record, replications, state
from .main import CDC, CDCError

RUNNING, LOST, FAILED = "running", "lost", "failed"
LATELY_S = 86400


@dataclass(frozen=True)
class Interrupted:
    """A replication that doesn't run and can go on. `settings` are those of its workspace; last_run is in seconds since 1970, or None."""
    name: str
    settings: Settings
    tables: list[str]
    last_run: float | None


@dataclass(frozen=True)
class Outcome:
    """What became of it.

    state      RUNNING, LOST (changes are missing, so only a new copy helps) or FAILED
    message    why it isn't running, without a password
    s3         it is running, but can't write to S3: why
    """
    state: str
    message: str = ""
    s3: str = ""


def interrupted(settings: Settings) -> list[Interrupted]:
    """Those of one connection that nobody stopped, and that aren't running now."""
    return [r for r in _not_running(settings) if state.interrupted(r.settings.warehouse)]


def paused(settings: Settings) -> list[Interrupted]:
    """Those of one connection that were stopped, ended with an error or never started. Not one that is being moved to another folder,
    because the move starts it again, and not one that seems to be run in another way, such as `cdc run --once` from cron."""
    return [r for r in _not_running(settings) if not state.interrupted(r.settings.warehouse)
            and not move_record.active(r.settings.warehouse) and not _run_by_others(r)]


def _run_by_others(r: Interrupted) -> bool:
    """Did it capture something lately, although nobody stopped a schedule and no error ended one?"""
    p = state.load(r.settings.warehouse)
    return bool(r.last_run and time.time() - r.last_run < LATELY_S and not state.stop_requested(r.settings.warehouse) and not (p and p.last_error))


def _not_running(settings: Settings) -> list[Interrupted]:
    """Every replication of one connection that is set up and doesn't run."""
    found = []
    for name, s in replications.active(settings).items():
        p = state.load(s.warehouse)
        if p and p.state == "replicating" and not state.runner_active(s.warehouse):
            found.append(Interrupted(name, s, p.tables, p.last_run["at"] if p.last_run else None))
    return found


def recover(settings: Settings) -> Outcome:
    """Go on with one replication, if no change was lost. `settings` are those of its workspace, with the password."""
    p = state.load(settings.warehouse)
    if p is None:
        return Outcome(FAILED, "It was removed meanwhile.")
    try:
        source = logs.of(settings)
        with source.connect(settings) as conn:
            source.check_restart(settings, conn, p)
        background.start(settings)
    except ReadElsewhere as error:                    # a new copy here would end the other one's replication
        return Outcome(FAILED, f"{error}. Use the newest copy of the project, on one computer only.")
    except LogBroken as error:
        with suppress(state.Busy, CDCError):          # so that its page offers a new copy
            CDC(settings).note_broken(error, p)
        return Outcome(LOST, f"{error}.")
    except Exception as error:
        return Outcome(FAILED, redact(str(error) or type(error).__name__, settings.dsn, settings.kind))
    return Outcome(RUNNING, s3=_s3_trouble(settings, p.folder) if is_s3(p.folder) else "")


def _s3_trouble(settings: Settings, folder: str) -> str:
    """Why S3 can't be used, such as a login that ended while the computer was off. The schedule keeps trying meanwhile."""
    try:
        s3.exists(f"{folder.rstrip('/')}/.pg2lake-check")         # one question, however many files there are
        return ""
    except Exception as error:
        kept = "Changes are saved on this computer" if logs.of(settings).SAVES_LOG else f"{LABELS[settings.kind]} keeps its log"
        return f"{(s3.explain(error) or str(error)).rstrip('.')}. {kept} until S3 can be used again."
