"""Dates that Postgres can hold and Python can't: infinite ones, and those before year 1 or after 9999. They stay text, written the
way DuckDB writes them, so that they can be compared with a copy's."""

import re

from psycopg import DataError
from psycopg.types.datetime import DateLoader, TimestampLoader, TimestamptzLoader


def duckdb_text(value: str) -> str:
    """A date or timestamp as DuckDB writes and reads it: "0044-03-15 (BC) 10:00:00" for Postgres's "0044-03-15 10:00:00 BC".
    DuckDB reads Postgres's form of some timestamps as the year 44 after Christ, without an error."""
    return re.sub(r"^(\S+)(.*) BC$", r"\1 (BC)\2", value)


def _or_text(loader: type) -> type:
    """psycopg's loader, but with text for values that Python has no date for."""
    class OrText(loader):
        def load(self, data):
            try:
                return super().load(data)
            except DataError:
                return duckdb_text(bytes(data).decode())
    return OrText


def keep_all(cursor) -> None:
    """Let a cursor return every date. Without this, one infinite date makes the whole query fail."""
    for name, loader in (("date", DateLoader), ("timestamp", TimestampLoader), ("timestamptz", TimestamptzLoader)):
        cursor.adapters.register_loader(name, _or_text(loader))
