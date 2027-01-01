"""What a source's log module hands to the rest of cdc/: the changes themselves, and what it found out about the source.

Nothing here belongs to one kind of database. A log module (see logs.py) turns its own log into these messages, in commit
order: Begin, then the changes of one transaction, then Commit. A Relation comes before the first change to its table.
Values are text, exactly as the log module's `converter` expects them. Positions are whole numbers that only go up.
"""

from dataclasses import dataclass
from typing import Any

# ---------------------------------------------------------------- changes

class _Unchanged:
    """Marks a large value that an update didn't change, and that the source therefore left out of its log."""

    def __repr__(self) -> str:
        """Its name, so it is recognised in error messages and logs."""
        return "UNCHANGED"


UNCHANGED = _Unchanged()


@dataclass(frozen=True)
class Begin:
    """Start of a transaction. The commit time is the source's own clock, in microseconds since 1970."""
    commit_lsn: int
    commit_time_us: int = 0
    transaction_id: int = 0


@dataclass(frozen=True)
class Commit:
    """End of a transaction. A copy at position `end_lsn` holds it: its commit_lsn is lower."""
    end_lsn: int


@dataclass(frozen=True)
class Relation:
    """A table's definition, sent before its first change and again after it changes.

    identity   positions of the columns whose old values come with an update or delete; None: the complete old row does
    """
    id: int
    schema: str
    table: str
    columns: tuple[tuple[str, int, int], ...]     # (name, type id, type modifier)
    identity: tuple[int, ...] | None = None


@dataclass(frozen=True)
class Insert:
    """A new row."""
    relation: int
    new: list


@dataclass(frozen=True)
class Update:
    """A changed row."""
    relation: int
    old: list | None      # None if the source sent none: then the key is the same
    new: list


@dataclass(frozen=True)
class Delete:
    """A removed row."""
    relation: int
    old: list             # at least the key columns are filled in


@dataclass(frozen=True)
class Truncate:
    """Tables that were emptied."""
    relations: tuple[int, ...]


@dataclass(frozen=True)
class OutOfDate:
    """The transaction may have changed more rows of these tables than the source has logged, so they must be copied again. Comes within
    the transaction."""
    tables: tuple[str, ...]
    why: str              # what happened, to continue "since 14:02: ..."


# ---------------------------------------------------------------- the source

# What checks are about, in this order. Each needs those before it, except the last, which doesn't need TABLES. For copying tables
# once, REPLICATION isn't needed.
GROUPS = NETWORK, LOGIN, SERVER, TABLES, REPLICATION = "Network", "Login", "Server", "Tables", "Replication"


@dataclass
class Check:
    """One requirement: is it met, and if not, what to do. `warning` is what the user should know although it is met.
    `freed_by_removal`: removing a replication from this source can be enough to meet it. `group`: one of GROUPS, or "" if the
    source doesn't sort its checks yet. `skipped`: it couldn't be checked, because something before it failed. `sql`: what an
    administrator can run to meet it, where the source's setup_sql collects it from here."""
    name: str
    ok: bool
    detail: str
    warning: str = ""
    freed_by_removal: bool = False
    group: str = ""
    skipped: bool = False
    sql: str = ""


def not_checked(failed: str) -> list[Check]:
    """One check for each group after the one that failed."""
    return [Check(group.lower(), False, "not checked", group=group, skipped=True) for group in GROUPS[GROUPS.index(failed) + 1:]]


@dataclass
class Table:
    """A table as replication sees it.

    keys        positions of the primary key columns; empty if complete rows are compared, because there is no
                key or it isn't stored exactly
    problems    why it can't be replicated (empty: it can)
    needs_full  the source has to be told to write complete old rows to its log (Postgres: REPLICA IDENTITY FULL)
    identity    the current REPLICA IDENTITY, as written in ALTER TABLE, to put it back later
    """
    name: str
    columns: list[tuple[str, int, int]]
    types: list[str]             # the source's names (int4, _text; "enum" for any enum)
    keys: list[int]
    problems: list[str]
    needs_full: bool = False
    identity: str = "DEFAULT"


@dataclass(frozen=True)
class LogStatus:
    """How the source's log is doing for one replication.

    state        the source's own word for it; MISSING or LOST if changes were deleted before they were read
    held_bytes   log the source keeps because this replication hasn't read it; None if it is MISSING, or if the source keeps its
                 log for a time of its own
    confirmed    the position up to which the source was told that everything is stored; 0 if it can't say
    saved_bytes  for a source whose log is saved on this computer: how much that takes now, and
    limit_bytes  how much it may take
    why_lost     why changes are missing, without a full stop, if they are
    """
    state: str
    held_bytes: int | None
    confirmed: int = 0
    saved_bytes: int | None = None
    limit_bytes: int | None = None
    why_lost: str = ""

    MISSING = "missing"
    LOST = "lost"

    @property
    def lost(self) -> bool:
        """Were changes deleted before they were read, so that only a new first snapshot helps?"""
        return self.state in (self.MISSING, self.LOST)


@dataclass(frozen=True)
class LogTexts:
    """What the interface says about a source's log where the sources differ. The pages are the same for all of them.

    log         what the source calls its log
    about       what it is, and how pg2lake uses it
    copying     what happens during the first copy
    creates     what setting up does to the source, and what to know about it
    since       what the number of log since the last run includes besides changes to the replicated tables
    kept        the name of the number that says how much log is kept for the replications, and
    kept_help   what that number means
    stopped     what happens to new changes while the schedule is stopped
    ends        what ending a replication means for the log, and for the source
    removes     what removing a replication deletes
    unlogged    what can change a table without being logged, and what is done then; "" if nothing can
    keep        why a connection isn't taken off the list while it has a replication
    sends       which values of a changed row the source sends, and
    sends_rows  the same for a table without a primary key
    """
    log: str
    about: str
    copying: str
    creates: str
    since: str
    kept: str
    kept_help: str
    stopped: str
    ends: str
    removes: str
    keep: str
    sends: str
    sends_rows: str
    unlogged: str = ""


class LoginRefused(ValueError):
    """The source doesn't accept this login. Trying again could lock the account, so it isn't one of a log module's CONNECTION_ERRORS."""


class LogBroken(Exception):
    """Replication can't continue from its position. The message says why, without a full stop."""


class ReadElsewhere(LogBroken):
    """Something else read on from our position, such as another copy of this project folder: changes are missing here."""


class LogWaits(Exception):
    """The log can't be read up to now yet, or there is no room to save it. Nothing is lost, and a later try can work. The
    message says why, without a full stop."""


@dataclass(frozen=True)
class Present:
    """The source at one moment, for `verify` (a log module's present_moment).

    position   its place in the log
    dsn        how to connect for reading it
    snapshot   the snapshot's name, if other sessions can show it too: adopt() does that
    con        otherwise the only connection that shows it: a DuckDB one with the source attached as `src`, in an open transaction.
               An error in it ends the transaction, and the snapshot is lost
    """
    position: int
    dsn: str
    snapshot: str = ""
    con: Any = None


class TooSlow(Exception):
    """The source didn't answer in the time given. The message says what it was waiting for."""
