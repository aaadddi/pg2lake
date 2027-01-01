"""Infinite dates in DuckDB's results.

Python has none, so DuckDB's Python client gives the first or last date there is, which can't be told from a real 9999-12-31.
"""

import datetime as dt

# What DuckDB gives for infinity and -infinity. Datetimes are compared without their zone.
_STAND_INS = {dt.date.max, dt.date.min, dt.datetime.max, dt.datetime.min}


def _may_be_infinite(value) -> bool:
    """Whether DuckDB could have meant infinity by this value."""
    if isinstance(value, dt.datetime):
        value = value.replace(tzinfo=None)
    return isinstance(value, dt.date) and value in _STAND_INS


def exact(con, sql: str, rows: list[tuple], limit: int) -> list[tuple]:
    """The rows of `sql`, which has just run on `con`, with "infinity" and "-infinity" as text. The query only runs again, with a
    question about these columns added, if there is a value that could be infinite."""
    if not any(_may_be_infinite(value) for row in rows for value in row):
        return rows
    # All of them: a query with random() can give other values the second time.
    types = [str(column[1]) for column in con.description]
    columns = [i for i, name in enumerate(types) if name.startswith(("DATE", "TIMESTAMP")) and not name.endswith("]")]
    width = len(rows[0])
    names = ", ".join(f"c{i}" for i in range(width))
    infinite = ", ".join(f"CASE WHEN isinf(c{i}) THEN CAST(c{i} AS VARCHAR) END" for i in columns)
    result = con.execute(f"SELECT {names}, {infinite} FROM ({sql}\n) AS q({names})")
    again = result.fetchmany(limit)
    if len(again) == limit:
        result.abort()                   # an unfinished result blocks the next statement on this connection
    out = []
    for row in again:
        values = list(row[:width])
        for i, text in zip(columns, row[width:]):
            values[i] = text or values[i]
        out.append(tuple(values))
    return out
