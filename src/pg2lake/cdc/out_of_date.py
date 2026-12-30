"""Tables whose copy may be out of date, because the source changed rows without logging it (changes.OutOfDate). They are copied again
by CDC._copy_again; here is which, when, and what the user is told.

A mark is saved in state.Pipeline.out_of_date, before the changes it came with are applied, so that a crash can't lose it:
    since      when it happened, in seconds since 1970
    why        what happened
    failed_at  when copying the table again last failed, and `error` why
"""

from ..formatting import duration_label, local_time

RETRY_S = 600                                # after a failure. With several tables, each try can hold up writes to the others for some seconds


def mark(p, tables: dict[str, tuple[str, float]]) -> list[str]:
    """Add tables {name: (why, since)} to the plan. Gives those that weren't marked yet: the first reason stays."""
    new = [t for t in tables if t not in p.out_of_date]
    for t in new:
        why, since = tables[t]
        p.out_of_date[t] = {"since": since, "why": why, "failed_at": 0, "error": ""}
    return new


def not_before(p, table: str) -> float:
    """When a marked table may be copied again: at once the first time, then every `copy_again_s` at most."""
    failed_at = p.out_of_date[table]["failed_at"]
    return max(_limit_ends(p, table), failed_at + RETRY_S if failed_at else 0)


def _limit_ends(p, table: str) -> float:
    """When `copy_again_s` have passed since it was last copied again. 0 if it never was."""
    return p.copied_at[table] + p.copy_again_s if table in p.copied_at else 0


def due(p, now: float) -> list[str]:
    """The tables to copy again now."""
    return [t for t in p.tables if t in p.out_of_date and not_before(p, t) <= now]


def failed(p, tables: list[str], error: str, now: float) -> None:
    """The marks stay, with the reason."""
    for t in tables:
        p.out_of_date[t] |= {"failed_at": now, "error": error}


def explained(p, table: str, now: float, copying: bool = False) -> str:
    """Why a marked table may be out of date, and when it is copied again. `copying`: a run is at work, so what is due is being copied."""
    m, when = p.out_of_date[table], not_before(p, table)
    text = f"{table} may be out of date since {local_time(m['since'])}: {m['why']}, and the database doesn't log what that changes here. "
    if m["error"]:
        text += f"Copying it again failed at {local_time(m['failed_at'])}: {m['error'].rstrip('.')}. "
    if when > now:
        text += f"`cdc run` copies it again after {local_time(when)}"
        if when == _limit_ends(p, table):
            text += f" (at most once every {duration_label(p.copy_again_s)}: `cdc set --copy-again-every`)"
    else:
        text += "It is being copied again" if copying else "`cdc run` copies it again in its next round"
    return text + "."


def warnings(p, now: float, copying: bool = False) -> dict[str, str]:
    """What the user should know, by table and stage."""
    out = {}
    for t, m in p.out_of_date.items():
        out[f"out of date {t} {m['since']} {m['failed_at']}"] = explained(p, t, now, copying)
    return out
