"""Infinite dates in DuckDB's results.

Python has none, so DuckDB's Python client gives the first or last date there is, which can't be told from a real 9999-12-31.
"""

import datetime as dt

# What DuckDB gives for infinity and -infinity. Datetimes are compared without their zone.
_STAND_INS = {dt.date.max, dt.date.min, dt.datetime.max, dt.datetime.min}


def _may_be_infinite(value) -> bool:
    """Whether DuckDB could have meant infinity by this value, or by one in this array."""
    if isinstance(value, (list, tuple)):
        return any(_may_be_infinite(one) for one in value)
    if isinstance(value, dt.datetime):
        value = value.replace(tzinfo=None)
    return isinstance(value, dt.date) and value in _STAND_INS


def _question(expression: str, sql_type: str, depth: int = 0) -> str | None:
    """SQL that gives the text of each infinite date and NULL for other dates, in the shape of the value: arrays stay arrays.
    None if the type has no dates."""
    if sql_type.endswith("]"):
        one = _question(f"x{depth}", sql_type[:sql_type.rindex("[")], depth + 1)
        return one and f"list_transform({expression}, lambda x{depth}: {one})"
    if sql_type.startswith(("DATE", "TIMESTAMP")):
        return f"CASE WHEN isinf({expression}) THEN CAST({expression} AS VARCHAR) END"
    return None


def _with_texts(value, texts):
    """A value with the answers to _question filled in."""
    if isinstance(texts, (list, tuple)):
        return type(value)(_with_texts(one, text) for one, text in zip(value, texts))
    return value if texts is None else texts


def exact(con, sql: str, rows: list[tuple], limit: int) -> list[tuple]:
    """The rows of `sql`, which has just run on `con`, with "infinity" and "-infinity" as text. The query only runs again, with a
    question about its dates added, if there is a value that could be infinite."""
    if not any(_may_be_infinite(value) for row in rows for value in row):
        return rows
    # All of them: a query with random() can give other values the second time.
    questions = {i: q for i, column in enumerate(con.description) if (q := _question(f"c{i}", str(column[1])))}
    width = len(rows[0])
    names = ", ".join(f"c{i}" for i in range(width))
    result = con.execute(f"SELECT {names}, {', '.join(questions.values())} FROM ({sql}\n) AS q({names})")
    again = result.fetchmany(limit)
    if len(again) == limit:
        result.abort()                   # an unfinished result blocks the next statement on this connection
    out = []
    for row in again:
        values = list(row[:width])
        for i, texts in zip(questions, row[width:]):
            values[i] = _with_texts(values[i], texts)
        out.append(tuple(values))
    return out
