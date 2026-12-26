"""One column of a source table, for display."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Column:
    """`type` is written the way the database writes it; `key`: part of the primary key."""
    name: str
    type: str
    nullable: bool
    key: bool
