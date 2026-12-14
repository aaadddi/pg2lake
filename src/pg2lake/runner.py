"""Run one query on Postgres and on every converted copy, and compare.

Each target runs once to warm up (timed separately as "first run"), then `runs` timed
runs give median, min and p95. Every target's result is compared with Postgres's.
"""

import threading
from dataclasses import dataclass

from .compare import RunResult, compare, run_lakehouse, run_postgres
from .config import Settings
from .formats import FORMATS

# One DuckDB connection serves every target (ORC/Arrow IPC are registered on it only),
# and a DuckDB connection must not run two queries at once.
_lock = threading.Lock()


def target_label(target: str) -> str:
    if target == "postgres":
        return "Postgres"
    if target == "iceberg":
        return "Iceberg (Parquet)"
    if target == "delta":
        return "Delta Lake (Parquet)"
    return FORMATS[target].label


def read_via(target: str) -> str:
    if target == "postgres":
        return "Postgres"
    if target == "iceberg":
        return "DuckDB iceberg_scan"
    if target == "delta":
        return "DuckDB delta_scan"
    f = FORMATS[target]
    return "DuckDB" if f.read_via == "duckdb" else "DuckDB via pyarrow"


@dataclass
class TargetRun:
    target: str
    result: RunResult
    match: bool | None = None       # vs Postgres; None for Postgres itself or when it couldn't run
    match_msg: str = ""

    @property
    def label(self) -> str:
        return target_label(self.target)


def run_all(settings: Settings, con, sql: str, targets: list[str], runs: int = 3,
            warmup: bool = True, on_progress=None) -> list[TargetRun]:
    """Postgres first (the reference), then each lakehouse target in order."""
    out = []
    steps = len(targets) + 1
    if on_progress:
        on_progress(0, steps, "Postgres")
    pg_res = run_postgres(settings, sql, runs=runs, warmup=warmup)
    out.append(TargetRun("postgres", pg_res))
    for i, t in enumerate(targets, 1):
        if on_progress:
            on_progress(i, steps, target_label(t))
        with _lock:
            r = run_lakehouse(con, sql, runs=runs, target=t, engine=target_label(t), warmup=warmup)
        tr = TargetRun(t, r)
        if not pg_res.error and not r.error:
            tr.match, tr.match_msg = compare(pg_res, r)
        elif r.error:
            tr.match_msg = r.error
        out.append(tr)
    if on_progress:
        on_progress(steps, steps, "done")
    return out


def verify_all(settings: Settings, con, table: str, targets: list[str]) -> list[tuple[str, bool, str]]:
    """Fingerprint `table` in Postgres once, then check each target's copy against it."""
    from .compare import verify_sql, verify_table

    pg_res = run_postgres(settings, verify_sql(settings, table), runs=1)
    out = []
    for t in targets:
        with _lock:
            ok, msg = verify_table(settings, table, con, target=t, pg_result=pg_res)
        out.append((t, ok, msg))
    return out
