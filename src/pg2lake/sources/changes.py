"""What a source's log module hands to the rest of cdc/: the changes themselves, and what it found out about the source.

Nothing here belongs to one kind of database. A log module (see logs.py) turns its own log into these messages, in commit
order: Begin, then the changes of one transaction, then Commit. A Relation comes before the first change to its table.
Values are text, exactly as the log module's `converter` expects them. Positions are whole numbers that only go up.
"""

from dataclasses import dataclass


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

@dataclass
class Check:
    """One requirement: is it met, and if not, what to do. `warning` is what the user should know although it is met."""
    name: str
    ok: bool
    detail: str
    warning: str = ""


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
    """
    state: str
    held_bytes: int | None
    confirmed: int = 0
    saved_bytes: int | None = None
    limit_bytes: int | None = None

    MISSING = "missing"
    LOST = "lost"

    @property
    def lost(self) -> bool:
        """Were changes deleted before they were read, so that only a new first snapshot helps?"""
        return self.state in (self.MISSING, self.LOST)


class LogBroken(Exception):
    """Replication can't continue from its position. The message says why, without a full stop."""


class ReadElsewhere(LogBroken):
    """Something else read on from our position, such as another copy of this project folder: changes are missing here."""


class LogWaits(Exception):
    """The log can't be read up to now yet, or there is no room to save it. Nothing is lost, and a later try can work. The
    message says why, without a full stop."""


class TooSlow(Exception):
    """The source didn't answer in the time given. The message says what it was waiting for."""
