"""Shared helpers that turn values from Postgres's log into the types the copy stores.

Postgres sends every value as text. DuckDB does the actual conversion, so the functions here either
prepare that text or build the SQL expression that converts it.
"""

import pyarrow as pa

from ..sources.changes import UNCHANGED

ICEBERG_TO_DUCKDB = {
    "int": "INTEGER", "long": "BIGINT", "float": "FLOAT", "double": "DOUBLE", "boolean": "BOOLEAN",
    "string": "VARCHAR", "binary": "BLOB", "date": "DATE", "timestamp": "TIMESTAMP", "timestamptz": "TIMESTAMPTZ",
}


def duckdb_type(iceberg_type) -> str:
    """The DuckDB type that holds the same values as an Iceberg column type."""
    name = str(iceberg_type)
    if name.startswith("decimal"):
        return name.upper()
    return ICEBERG_TO_DUCKDB[name]


def typed_sql(expression: str, sql_type: str) -> str:
    """SQL that converts a text expression from the log to `sql_type`. Binary values arrive as \\x0a1b."""
    if sql_type == "BLOB":
        return f"unhex(substr({expression}, 3))"
    return f"CAST({expression} AS {sql_type})"


def display_sql(expression: str, sql_type: str) -> str:
    """SQL that writes a typed value back as exact text, for the change log."""
    if sql_type == "BLOB":
        return f"'\\x' || lower(hex({expression}))"
    return f"CAST({expression} AS VARCHAR)"


def to_copy_text(value, convert):
    """One log value as the text the copy expects. NULL and UNCHANGED pass through as they are."""
    if value is None or value is UNCHANGED or convert is None:
        return value
    return convert(value)


def text_array(values: list) -> pa.Array:
    """Values as an Arrow text column, with NULL where Postgres sent no value."""
    return pa.array([None if v is UNCHANGED else v for v in values], pa.string())


def unchanged_array(values: list) -> pa.Array:
    """Marks which values Postgres left out because they didn't change."""
    return pa.array([v is UNCHANGED for v in values], pa.bool_())
