"""Run SQL on Postgres and DuckDB, time it, and decide whether two results are the same.

  check_sql        guard: only one read-only SELECT / WITH statement gets through
  run_postgres     Postgres, read-only, N timed runs
  run_lakehouse    DuckDB over the converted copies (the other engines live in engines.py)
  compare          same rows in any order: exact for integers and decimals, tolerant for floats
  verify_sql       a one-row fingerprint of a whole table (count, sums, min/max, lengths, nulls);
                   verify/rowcheck.py compares the rows themselves
"""

import datetime as dt
import math
import re
import statistics
import time
from dataclasses import dataclass, field
from decimal import ROUND_HALF_EVEN, ROUND_HALF_UP, Decimal

from psycopg import IsolationLevel
from psycopg.sql import SQL
from psycopg.types.string import TextLoader

from .. import sources
from ..connection.config import Settings
from ..sources.postgres import dates
from ..sources.postgres import source as pg
from . import infinite

# Running arbitrary user SQL against the source needs that source's own SQL dialect, so today
# this only works for Postgres. A MySQL source still converts and verifies (through DuckDB, see
# verify/rowcheck.py); it just can't be the live reference for Query and Benchmark yet.
LIVE_QUERY_KINDS = ("postgres",)

# Results are fetched up to this many rows (+1 to detect more). Bigger results are timed but
# not compared: keeping millions of rows from every engine in memory is not the point.
MAX_ROWS = 10_000


class UnsafeQuery(ValueError):
    """Raised by check_sql for anything but one read-only SELECT / WITH statement."""
    pass


def check_sql(sql: str) -> str:
    """Allow a single read-only SELECT / WITH statement."""
    cleaned = sql.strip().rstrip(";").strip()
    # Blank out string literals, then comments, so a ';' or a keyword inside them doesn't count.
    no_strings = re.sub(r"'(?:[^']|'')*'", "''", cleaned)
    no_comments = re.sub(r"--[^\n]*|/\*.*?\*/", " ", no_strings, flags=re.S)
    if ";" in no_comments:
        raise UnsafeQuery("Only one statement at a time.")
    first = no_comments.strip().split(None, 1)[0].lower() if no_comments.strip() else ""
    if first not in {"select", "with"}:
        raise UnsafeQuery("Only SELECT (or WITH ... SELECT) queries are allowed.")
    return cleaned


@dataclass
class RunResult:
    """One query on one engine and target: the result rows and the timings.

    times holds the timed runs only; a warm-up run, if any, is kept apart in `cold`, so caches
    and metadata loading don't skew the median. rows are capped at MAX_ROWS (`truncated` says
    so), and a failure is captured in `error` instead of raised, so one broken target doesn't
    stop the comparison.
    """
    engine: str
    columns: list[str] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    truncated: bool = False
    times: list[float] = field(default_factory=list)  # seconds, one per timed run
    error: str | None = None
    cold: float | None = None  # seconds for the warm-up run, when there was one (not in `times`)
    types: list[str] = field(default_factory=list)  # Postgres's names of the columns' types; only from run_postgres

    @property
    def first(self) -> float | None:
        """The first run's seconds: the warm-up run if there was one, else the first timed run."""
        if self.cold is not None:
            return self.cold
        return self.times[0] if self.times else None

    @property
    def p95(self) -> float | None:
        """95th percentile of the timed runs (inclusive method; with one run, that run)."""
        if len(self.times) < 2:
            return self.times[0] if self.times else None
        return statistics.quantiles(self.times, n=20, method="inclusive")[18]

    @property
    def best(self) -> float | None:
        """Fastest timed run, in seconds."""
        return min(self.times) if self.times else None

    @property
    def median(self) -> float | None:
        """Median of the timed runs, in seconds: the number the comparison is based on."""
        return statistics.median(self.times) if self.times else None


def run_postgres(settings: Settings, sql: str, runs: int = 3, timeout_s: int = 120, warmup: bool = False,
                 snapshot: str = "") -> RunResult:
    """Run `sql` on Postgres `runs` times. With `warmup`, one extra first run is timed as `cold`. `snapshot`: the name of an
    exported snapshot to read, instead of the present data."""
    res = RunResult(engine="Postgres")
    if settings.kind not in LIVE_QUERY_KINDS:
        res.error = (f"Live queries against {sources.LABELS[settings.kind]} aren't supported yet (only "
                     "Postgres); Convert, Storage and Verify work for any source.")
        return res
    try:
        sql = check_sql(sql)
        with pg.connect(settings, read_only=True, timeout_s=timeout_s) as conn, conn.cursor() as cur:
            if snapshot:
                conn.commit()                    # the connection's settings; a snapshot must come first in a transaction
                conn.isolation_level = IsolationLevel.REPEATABLE_READ
                cur.execute(SQL("SET TRANSACTION SNAPSHOT {}").format(snapshot))
            # As text, like in the copies: Python has no months, so "1 mon" would become 30 days.
            cur.adapters.register_loader("interval", TextLoader)
            dates.keep_all(cur)
            for i in range(runs + warmup):   # warmup is a bool: one extra run when True
                start = time.perf_counter()
                cur.execute(sql)
                rows = cur.fetchmany(MAX_ROWS + 1)   # fetching is part of the time, as for every engine
                elapsed = time.perf_counter() - start
                if warmup and i == 0:
                    res.cold = elapsed
                else:
                    res.times.append(elapsed)
            res.columns = [d.name for d in cur.description]
            res.types = [t.name if (t := cur.adapters.types.get(d.type_code)) else "" for d in cur.description]
            res.truncated = len(rows) > MAX_ROWS
            res.rows = rows[:MAX_ROWS]
    except Exception as e:  # shown in the UI / CLI
        res.error = f"{type(e).__name__}: {e}"
    return res


def run_lakehouse(con, sql: str, runs: int = 3, target: str | None = None, engine: str | None = None,
                  warmup: bool = False) -> RunResult:
    """Run on DuckDB. With `target` (a schema from lakehouse.connect_all, e.g. 'orc'), unqualified
    table names resolve to that target's views, and the query runs on `con` itself."""
    res = RunResult(engine=engine or ("Lakehouse (DuckDB + Iceberg)" if target is None else f"DuckDB · {target}"))
    try:
        sql = check_sql(sql)
        if target is None:
            cur = con.cursor()
        else:
            # pyarrow datasets (ORC, Arrow IPC) are registered on `con` and invisible from a cursor.
            cur = con
            cur.execute(f"SET search_path = '{target}'")
        for i in range(runs + warmup):
            start = time.perf_counter()
            result = cur.execute(sql)
            rows = result.fetchmany(MAX_ROWS + 1)
            elapsed = time.perf_counter() - start
            if warmup and i == 0:
                res.cold = elapsed
            else:
                res.times.append(elapsed)
            # DuckDB 2: an unfinished result blocks the next statement on this connection.
            if len(rows) > MAX_ROWS:
                result.abort()
        res.columns = [d[0] for d in cur.description]
        rows = infinite.exact(cur, sql, rows, MAX_ROWS + 1)
        res.truncated = len(rows) > MAX_ROWS
        res.rows = rows[:MAX_ROWS]
    except Exception as e:
        res.error = f"{type(e).__name__}: {e}"
    return res


def _dates_as_text(v):
    """An array with its dates written the way _norm does. Inner arrays stay arrays, and other values stay as they are."""
    if isinstance(v, (list, tuple)):
        return [_dates_as_text(one) for one in v]
    return _norm(v) if isinstance(v, dt.date) else v


def _norm(v):
    """Make equal values from both engines compare equal."""
    if v is None:
        return None
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, Decimal)):
        return Decimal(v)  # exact types stay exact
    if isinstance(v, float):
        return v
    if isinstance(v, dt.datetime):
        # A moment in time, whatever zone the engine labels it with. Some engines return zone-less
        # values as UTC or drop the zone (Avro), so a value without a zone is read as UTC.
        if v.tzinfo is not None:
            v = v.astimezone(dt.timezone.utc).replace(tzinfo=None)
        if v.time() == dt.time(0):
            return v.date().isoformat()  # Postgres date_trunc gives a timestamp, DuckDB a date
        return v.isoformat()
    if isinstance(v, dt.date):
        return v.isoformat()
    if isinstance(v, (list, tuple)):
        return str(_dates_as_text(v))
    return str(v)


def _sort_key(row):
    """Sort key that orders rows the same way whatever types each engine returned.

    Results are compared ignoring row order, so both sides are sorted first. Numbers sort by
    value (int, float and Decimal mixed), other values by their text, NULLs last.
    """
    def k(x):
        if x is None:
            return (2, 0.0, "")
        if isinstance(x, (float, Decimal)):
            return (0, float(x), "")
        return (1, 0.0, str(x))
    return tuple(k(x) for x in row)


# A computed decimal (AVG, division) may carry fewer digits in one engine: Spark's AVG on
# DECIMAL(p, s) returns scale s + 4, Postgres up to 16+. Such values are compared at the coarser
# scale, only when that scale is at least this, so stored decimals (scale 2 in TPC-H) and every
# integer still compare exactly: a +1 change is never rounded away.
COMPUTED_DECIMAL_MIN_SCALE = 4


def _scale(d: Decimal) -> int:
    """Number of digits after the decimal point (0 for integers and non-finite values)."""
    return max(0, -d.as_tuple().exponent) if d.is_finite() else 0


def _same(a, b) -> bool:
    """Whether two normalized values are equal, by pg2lake's rules.

    - integers and decimals: exactly equal (a float tolerance once hid a +1 in a 22-billion sum),
      except computed decimals at 4+ decimal places, compared at the shorter precision;
    - a float on either side (AVG, double columns): relative tolerance 1e-9;
    - anything else: ==.
    """
    if isinstance(a, Decimal) and isinstance(b, Decimal):
        if a == b:
            return True  # integers and decimals must match exactly...
        sa, sb = _scale(a), _scale(b)
        coarse = min(sa, sb)
        if sa != sb and coarse >= COMPUTED_DECIMAL_MIN_SCALE:  # ...unless one engine kept fewer digits
            fine, other = (a, b) if sa > sb else (b, a)
            q = Decimal(1).scaleb(-coarse)
            return any(fine.quantize(q, rounding=r) == other for r in (ROUND_HALF_UP, ROUND_HALF_EVEN))
        return False
    if isinstance(a, (float, Decimal)) and isinstance(b, (float, Decimal)):
        # at least one side is floating point (e.g. AVG): allow rounding noise
        fa, fb = float(a), float(b)
        return (math.isnan(fa) and math.isnan(fb)) or math.isclose(fa, fb, rel_tol=1e-9, abs_tol=1e-9)
    return a == b


def _empty_fingerprint(r: RunResult) -> bool:
    """A table fingerprint (verify_sql) of zero rows. SUM / MIN of nothing is NULL in Postgres but
    0 or 1970-01-01 in ClickHouse, so only the row count can be compared."""
    return bool(r.columns) and r.columns[0] == "row_count" and len(r.rows) == 1 and r.rows[0][0] == 0


def compare(a: RunResult, b: RunResult) -> tuple[bool, str]:
    """Same rows (order ignored), with a small tolerance for numbers."""
    if a.error or b.error:
        return False, "One side failed, nothing to compare."
    if a.truncated or b.truncated:
        return False, f"Results over {MAX_ROWS:,} rows are not compared."
    if len(a.columns) != len(b.columns):
        return False, f"Different column counts: {len(a.columns)} vs {len(b.columns)}."
    if _empty_fingerprint(a) and _empty_fingerprint(b):
        return True, "Identical results (both tables are empty)."
    if len(a.rows) != len(b.rows):
        return False, f"Different row counts: {len(a.rows):,} vs {len(b.rows):,}."
    ra = sorted((tuple(_norm(v) for v in r) for r in a.rows), key=_sort_key)
    rb = sorted((tuple(_norm(v) for v in r) for r in b.rows), key=_sort_key)
    for i, (x, y) in enumerate(zip(ra, rb)):
        for j, (vx, vy) in enumerate(zip(x, y)):
            if not _same(vx, vy):
                return False, f"First difference: row {i + 1}, column {a.columns[j]!r}: {vx!r} vs {vy!r}."
    return True, f"Identical results ({len(ra):,} row{'' if len(ra) == 1 else 's'})."


# ---- verify: totals per column (verify/rowcheck.py compares the rows themselves) ----

NUMERIC_TYPES = {"smallint", "integer", "bigint", "numeric", "real", "double precision"}
TIME_TYPES = {"date", "timestamp without time zone", "timestamp with time zone"}
TEXT_TYPES = {"text", "character varying", "character"}
# Everything else (uuid, json, arrays, enums, ...) is fingerprinted by its non-null count only.
VALUE_CHECKED = NUMERIC_TYPES | TIME_TYPES | TEXT_TYPES | {"boolean"}


def weak_note(columns: list[tuple[str, str]]) -> str:
    """" Non-null count only for: a, b." for columns whose values the totals can't check."""
    weak = [n for n, t in columns if t not in VALUE_CHECKED]
    return f" Non-null count only for: {', '.join(weak)}." if weak else ""


def _quote(name: str) -> str:
    """Quote an identifier (embedded quotes doubled)."""
    return '"' + name.replace('"', '""') + '"'


def verify_sql(columns: list[tuple[str, str]], source: str) -> str:
    """One query, valid in every engine, with totals per column. `columns` is [(name, Postgres type)]
    and `source` what to select from (a quoted table name or a subquery)."""
    parts = ["COUNT(*) AS row_count"]
    for name, typ in columns:
        q = _quote(name)
        if typ == "real":
            # Postgres sums `real` in single precision; * 1.0 makes every engine use double.
            parts.append(f"SUM({q} * 1.0) AS {_quote('sum_' + name)}")
        elif typ in NUMERIC_TYPES:
            parts.append(f"SUM({q}) AS {_quote('sum_' + name)}")
        elif typ in TIME_TYPES:
            parts += [f"MIN({q}) AS {_quote('min_' + name)}", f"MAX({q}) AS {_quote('max_' + name)}"]
        elif typ in TEXT_TYPES:
            parts.append(f"SUM(CHAR_LENGTH({q})) AS {_quote('len_' + name)}")
        elif typ == "boolean":
            parts.append(f"SUM(CASE WHEN {q} THEN 1 ELSE 0 END) AS {_quote('true_' + name)}")
        parts.append(f"COUNT({q}) AS {_quote('nonnull_' + name)}")
    return f"SELECT {', '.join(parts)} FROM {source}"
