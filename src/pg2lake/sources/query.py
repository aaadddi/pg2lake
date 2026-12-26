"""Look at a table in the source database, and run one query on the source and on copies (the Tables page).

  count_rows      how many rows tables have, exactly where that is quick
  first_rows      a table's first rows, from the source
  starter_query   a query to begin with, that gives the same answer everywhere
  run_places      one query on the source and on copies, with times and whether the results are the same

Works for every kind of source. Copies are read with DuckDB, which can read all of them.
"""

import json
import re
import struct
import time
from dataclasses import dataclass, replace
from functools import cache

import duckdb

from .. import sources
from ..connection.config import Settings
from ..query import compare
from ..query.compare import MAX_ROWS, RunResult
from ..query.runner import missing_copies, target_label
from .mysql_query import run_mysql, to_duckdb_sql

SOURCE = "source"                        # the place that is the database itself
QUICK_TABLE_BYTES = 20 << 20             # tables up to this size are counted for a list; larger ones are estimated
_ORDERED_TYPES = re.compile(r"(small|big|medium|tiny)?int|integer|numeric|decimal|date|timestamp", re.I)


def run_source(settings: Settings, sql: str, runs: int = 1, timeout_s: float = 120) -> RunResult:
    """Run a query on the source database, in its own SQL."""
    run = run_mysql if settings.kind == "mysql" else compare.run_postgres
    return run(settings, sql, runs=runs, timeout_s=timeout_s)


def quote(settings: Settings, name: str) -> str:
    """A name as the source writes it: left alone if it is simple, quoted if not."""
    if re.fullmatch(r"[a-z_][a-z0-9_]*", name) and name not in _reserved():
        return name
    return "`" + name.replace("`", "``") + "`" if settings.kind == "mysql" else '"' + name.replace('"', '""') + '"'


# Words MySQL reserves and DuckDB and Postgres don't.
_RESERVED_IN_MYSQL = frozenset("accessible add alter before between bigint binary blob change char character condition continue "
                               "convert cube cursor databases database day_hour dec decimal declare delayed delete describe "
                               "double drop dual each elseif empty enclosed escaped exit explain float force fulltext function "
                               "generated get grouping groups high_priority hour_minute if ignore index infile insert int "
                               "integer interval io_after_gtids iterate json_table key keys kill leave linear lines load lock "
                               "long longblob longtext loop low_priority match maxvalue mediumint middleint mod modifies numeric "
                               "of optimize option optionally out outfile over partition percent_rank precision procedure purge "
                               "range rank read reads real recursive regexp release rename repeat replace require resignal "
                               "restrict return revoke rlike row row_number rows schema schemas sensitive separator set show "
                               "signal smallint spatial specific sql ssl starting stored straight_join system terminated "
                               "tinyint trigger undo unlock unsigned update usage use utc_date values varbinary varchar "
                               "varying virtual while window write xor year_month zerofill".split())


@cache
def _reserved() -> frozenset[str]:
    """Words that need quotes when they are a name, in any of the databases. DuckDB took its list from Postgres."""
    with duckdb.connect() as con:
        words = con.execute("SELECT keyword_name FROM duckdb_keywords() WHERE keyword_category <> 'unreserved'").fetchall()
    return _RESERVED_IN_MYSQL | {w for w, in words}


# ---------------------------------------------------------------- one table

def count_rows(settings: Settings, tables: list[str], budget_s: float = 4,
               quick_bytes: float = QUICK_TABLE_BYTES) -> dict[str, tuple[int | None, bool]]:
    """{table: (rows, exact)}. Tables over `quick_bytes`, and those the time isn't enough for, get the database's own
    estimate, or None if it has none."""
    stats = sources.all_table_stats(settings)
    out, deadline = {}, time.monotonic() + budget_s
    for table in sorted(tables, key=lambda t: stats.get(t, (None, 0))[1]):
        estimate, size = stats.get(table, (None, 0))
        left = deadline - time.monotonic()
        if size <= quick_bytes and left > 0:
            r = run_source(settings, f"SELECT COUNT(*) FROM {quote(settings, table)}", timeout_s=left)
            if not r.error:
                out[table] = (int(r.rows[0][0]), True)
                continue
        out[table] = (estimate, False)
    return out


def first_rows(settings: Settings, table: str, limit: int = 100) -> RunResult:
    """The first rows of a table in the source."""
    return run_source(settings, f"SELECT * FROM {quote(settings, table)} LIMIT {int(limit)}", timeout_s=20)


def starter_query(settings: Settings, table: str, columns: list[sources.Column]) -> str:
    """The first 100 rows by primary key: without an order, each place may pick other rows. Text keys are left out, since
    databases order text differently. Without a usable key, the number of rows."""
    key = [c for c in columns if c.key]
    if key and all(_ORDERED_TYPES.match(c.type) for c in key):
        order = ", ".join(quote(settings, c.name) for c in key)
        return f"SELECT *\nFROM {quote(settings, table)}\nORDER BY {order}\nLIMIT 100"
    return f"SELECT COUNT(*) AS row_count\nFROM {quote(settings, table)}"


# ---------------------------------------------------------------- one query in several places

@dataclass
class PlaceResult:
    """What a query gave in one place. `same`: equal to the source's result, None if that can't be said (`note`)."""
    place: str                           # SOURCE or a copy's format
    label: str
    result: RunResult
    same: bool | None = None
    note: str = ""


def place_label(settings: Settings, place: str) -> str:
    """The name shown for a place."""
    return f"{sources.LABELS[settings.kind]} (source)" if place == SOURCE else target_label(place)


def run_places(settings: Settings, duck, sql: str, places: list[str], runs: int = 3) -> list[PlaceResult]:
    """Run the query everywhere, the source first, `runs` timed runs each. Every copy is compared with the source."""
    out = []
    copy_sql = to_duckdb_sql(sql) if settings.kind == "mysql" else sql
    missing = missing_copies({"duckdb": duck}, copy_sql, [p for p in places if p != SOURCE])
    for place in sorted(places, key=lambda p: p != SOURCE):
        label = place_label(settings, place)
        if place == SOURCE:
            out.append(PlaceResult(place, label, run_source(settings, sql, runs)))
        elif place in missing:
            out.append(PlaceResult(place, label, RunResult(engine=label, error=missing[place])))
        else:
            out.append(PlaceResult(place, label, duck.run(copy_sql, place, runs=runs, engine_label=label)))
    if out and out[0].place == SOURCE:
        for other in out[1:]:
            other.same, other.note = _compare(out[0].result, other.result)
    return out


def _compare(source: RunResult, copy: RunResult) -> tuple[bool | None, str]:
    """Whether two results are the same, and what is different. None if they can't be compared."""
    if source.error or copy.error:
        return None, "Nothing to compare, because the query failed."
    if source.truncated or copy.truncated:
        return None, f"Results over {MAX_ROWS:,} rows aren't compared. Add a LIMIT, or count or sum instead."
    return compare.compare(*_same_form(source, copy))


def _same_form(source: RunResult, copy: RunResult) -> tuple[RunResult, RunResult]:
    """Both results with every value written the way copies hold it, so that only real differences are left."""
    if len(source.columns) != len(copy.columns):
        return source, copy
    types = source.types or [""] * len(source.columns)
    # Copies hold JSON and arrays as text.
    nested = [any(isinstance(row[i], (dict, list)) for row in source.rows) for i in range(len(types))]
    left = [[_canonical_json if n else _AS_COPIED.get(t) for t, n in zip(types, nested)], source]
    right = [[_canonical_json if n else None for n in nested], copy]
    return tuple(replace(result, rows=[tuple(v if f is None or v is None else f(v) for f, v in zip(convert, row))
                                       for row in result.rows]) for convert, result in (left, right))


def _single_precision(value: float) -> float:
    """A `real` as the number it really is: Postgres shows 0.33333334 for 0.3333333432674408."""
    try:
        return struct.unpack("f", struct.pack("f", value))[0]
    except OverflowError:                # as a result of a calculation it can be out of range
        return value


def _with_mask(value) -> str:
    """An `inet` with its mask, which Postgres leaves out for a single address."""
    text = str(value)
    return text if "/" in text else f"{text}/{128 if ':' in text else 32}"


_AS_COPIED = {"float4": _single_precision, "bpchar": lambda v: v.rstrip(" "), "inet": _with_mask,
              "interval": lambda v: re.sub(r"\bmon(s?)\b", r"month\1", v)}


def _canonical_json(value) -> str:
    """JSON text that is equal for equal values."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return value
    return json.dumps(value, sort_keys=True, default=str)
