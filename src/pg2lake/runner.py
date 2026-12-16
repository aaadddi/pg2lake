"""Run one query on Postgres and on every (engine, target) pair, and compare.

A key names what to run on: "parquet" is DuckDB on the Parquet copy, "clickhouse:parquet"
is ClickHouse on the same files. Each key runs once to warm up (timed separately as
"first run"), then `runs` timed runs give median, min and p95. Every result is compared
with Postgres's. Pairs an engine can't read come back as "not supported", with the reason.
"""

from dataclasses import dataclass

from .compare import RunResult, compare, run_postgres
from .config import Settings
from .engines import ENGINE_LABELS, Engine
from .formats import FORMATS

TARGET_LABELS = {"postgres": "Postgres", "iceberg": "Iceberg (Parquet)", "delta": "Delta Lake (Parquet)"}


def split_key(key: str) -> tuple[str, str]:
    """"clickhouse:orc" -> ("clickhouse", "orc"); a bare target means DuckDB: "orc" -> ("duckdb", "orc")."""
    engine, _, target = key.rpartition(":")
    return engine or "duckdb", target


def make_key(engine: str, target: str) -> str:
    """Inverse of split_key: DuckDB keys stay bare, so DuckDB-only keys from before engines existed still work."""
    return target if engine == "duckdb" else f"{engine}:{target}"


def target_label(key: str) -> str:
    """Human label for a key: "Iceberg (Parquet) · ClickHouse"; DuckDB and Postgres keys have no suffix."""
    engine, target = split_key(key)
    base = TARGET_LABELS.get(target) or FORMATS[target].label
    return base if engine == "duckdb" or target == "postgres" else f"{base} · {ENGINE_LABELS[engine]}"


def read_via(key: str) -> str:
    """How the key's data is read, for the "read via" column (e.g. "DuckDB via pyarrow")."""
    engine, target = split_key(key)
    if target == "postgres":
        return "Postgres"
    if engine == "spark":
        return "Spark " + ("iceberg" if target == "iceberg" else "delta" if target == "delta" else target)
    if engine == "clickhouse":
        return "ClickHouse " + ("icebergLocal" if target == "iceberg" else "file()")
    if target == "iceberg":
        return "DuckDB iceberg_scan"
    if target == "delta":
        return "DuckDB delta_scan"
    return "DuckDB" if FORMATS[target].read_via == "duckdb" else "DuckDB via pyarrow"


def all_keys(engines: dict[str, Engine], table: str | None = None) -> list[str]:
    """Every readable (engine, target) key, optionally only those that have `table`."""
    order = ["iceberg", "delta", *FORMATS]
    keys = []
    for name, eng in engines.items():
        for t in order:
            if t in eng.targets and (table is None or table in eng.targets[t]):
                keys.append(make_key(name, t))
    return keys


def unsupported_keys(engines: dict[str, Engine], wanted_targets: list[str]) -> dict[str, str]:
    """Keys for targets that exist somewhere but that an engine can't read, with the reason."""
    out = {}
    for name, eng in engines.items():
        for t in wanted_targets:
            if t in eng.unsupported and t not in eng.targets:
                out[make_key(name, t)] = eng.unsupported[t]
    return out


@dataclass
class TargetRun:
    """One row of a comparison: a key, its RunResult and whether it matched Postgres."""
    target: str                     # key, e.g. "orc" or "clickhouse:orc"
    result: RunResult
    match: bool | None = None       # vs Postgres; None for Postgres itself, errors and unsupported pairs
    match_msg: str = ""
    supported: bool = True

    @property
    def label(self) -> str:
        """Human label of the key (see target_label)."""
        return target_label(self.target)

    @property
    def engine(self) -> str:
        """Engine name for display: Postgres, DuckDB, ClickHouse or Spark."""
        return "Postgres" if self.target == "postgres" else ENGINE_LABELS[split_key(self.target)[0]]


def run_all(settings: Settings, engines: dict[str, Engine], sql: str, keys: list[str], runs: int = 3,
            warmup: bool = True, on_progress=None, unsupported: dict[str, str] | None = None) -> list[TargetRun]:
    """Postgres first (the reference), then each key in order; `unsupported` keys are listed, not run."""
    out = []
    steps = len(keys) + 1
    if on_progress:
        on_progress(0, steps, "Postgres")
    pg_res = run_postgres(settings, sql, runs=runs, warmup=warmup)
    out.append(TargetRun("postgres", pg_res))
    for i, key in enumerate(keys, 1):
        if on_progress:
            on_progress(i, steps, target_label(key))
        engine, target = split_key(key)
        r = engines[engine].run(sql, target, runs=runs, warmup=warmup, engine_label=target_label(key))
        tr = TargetRun(key, r)
        if not pg_res.error and not r.error:
            tr.match, tr.match_msg = compare(pg_res, r)
        elif r.error:
            tr.match_msg = r.error
        out.append(tr)
    for key, why in (unsupported or {}).items():
        out.append(TargetRun(key, RunResult(engine=target_label(key)), match_msg=f"not supported: {why}",
                             supported=False))
    if on_progress:
        on_progress(steps, steps, "done")
    return out


def verify_all(settings: Settings, engines: dict[str, Engine], table: str, keys: list[str]) -> list[tuple[str, bool, str]]:
    """Fingerprint `table` in Postgres once, then check each key's copy against it."""
    from .compare import verify_sql, weak_note

    weak = weak_note(settings, table)
    sql = verify_sql(settings, table)
    pg_res = run_postgres(settings, sql, runs=1)
    out = []
    for key in keys:
        engine, target = split_key(key)
        r = engines[engine].run(sql, target, runs=1, engine_label=target_label(key))
        if pg_res.error or r.error:
            out.append((key, False, pg_res.error or r.error))
            continue
        ok, msg = compare(pg_res, r)
        if ok:
            msg = (f"{pg_res.rows[0][0]:,} rows match; {len(pg_res.columns)} column fingerprints "
                   "(sums, min/max, lengths, null counts) match." + weak)
        out.append((key, ok, msg))
    return out


def summary_rows(results: list[TargetRun]) -> list[dict]:
    """One summary row per target, fastest first (Postgres included), times in ms."""
    pg_res = results[0].result

    def ms(v):
        return round(v * 1000, 3) if v is not None else None

    rows = []
    for r in results:
        x = r.result
        if not r.supported:
            match = "not supported"
        elif x.error:
            match = "error"
        else:
            match = "reference" if r.target == "postgres" else ("yes" if r.match else "no")
        _, target = split_key(r.target)
        rows.append({
            "key": r.target,
            "target": r.label,
            "format": "postgres" if r.target == "postgres" else target,
            "engine": r.engine,
            "read_via": read_via(r.target),
            "match": match,
            "median_ms": ms(x.median), "min_ms": ms(x.best), "p95_ms": ms(x.p95), "first_ms": ms(x.first),
            "rows": len(x.rows),
            "vs_postgres": round(pg_res.median / x.median, 2) if x.median and not pg_res.error else None,
            "runs_ms": [ms(t) for t in x.times],
            "error": x.error or ("" if r.match is True or r.target == "postgres" else r.match_msg),
        })
    return sorted(rows, key=lambda d: (d["match"] == "not supported", d["median_ms"] is None, d["median_ms"] or 0))
