"""Run one query on Postgres and on every (engine, target) pair, and compare.

A key names what to run on: "parquet" is DuckDB on the Parquet copy, "clickhouse:parquet"
is ClickHouse on the same files. Each key runs once to warm up (timed separately as
"first run"), then `runs` timed runs give median, min and p95. Every result is compared
with Postgres's. Pairs that can't run are listed with the reason: "not supported" when the engine
can't read the format, "no copy" when a table in the query was never copied to it.
"""

import sqlite3
import time
import warnings
from dataclasses import dataclass

import duckdb

from .. import sources
from ..connection import workspaces
from ..connection.config import Settings, redact
from ..copies.formats import DROPPED, FORMATS
from ..storage import s3
from ..verify import checks
from ..verify.rowcheck import DIFFERENT, FAILED, MATCHED, OUTDATED, WAITING
from .compare import RunResult, compare, run_postgres
from .engines import ENGINE_LABELS, Engine

# Why a pair wasn't run; also the "match" value of its row in summaries and saved benchmarks.
NOT_SUPPORTED, NO_COPY = "not supported", "no copy"
NOT_RUN = (NOT_SUPPORTED, NO_COPY)

VERIFY_TIMEOUT_S = 60       # for bringing a replicated table up to date before it is compared

TARGET_LABELS = {"postgres": "Postgres", "iceberg": "Iceberg (Parquet)", "delta": "Delta Lake (Parquet)"}


def split_key(key: str) -> tuple[str, str]:
    """"clickhouse:iceberg" -> ("clickhouse", "iceberg"); a bare target means DuckDB: "iceberg" -> ("duckdb", "iceberg")."""
    engine, _, target = key.rpartition(":")
    return engine or "duckdb", target


def make_key(engine: str, target: str) -> str:
    """Inverse of split_key: DuckDB keys stay bare, so DuckDB-only keys from before engines existed still work."""
    return target if engine == "duckdb" else f"{engine}:{target}"


def format_label(target: str) -> str:
    """Human label for a target without engine: "Parquet", "Iceberg (Parquet)", or "Iceberg (backup)" for the replication
    called backup. Saved benchmarks and checks can still name a format that was dropped."""
    _, at, name = target.partition("@")
    return f"Iceberg ({name})" if at else TARGET_LABELS.get(target) or {**DROPPED, **{f.name: f.label for f in FORMATS.values()}}[target]


def in_order(targets) -> list[str]:
    """Targets in the order they are shown: Iceberg (the main replication first), Delta, Parquet, then the formats that only
    saved benchmarks still have."""
    iceberg = sorted((t for t in targets if workspaces.is_iceberg(t)), key=lambda t: (t != "iceberg", t))
    return iceberg + [t for t in ("delta", *FORMATS, *DROPPED) if t in targets]


def target_label(key: str) -> str:
    """Human label for a key: "Iceberg (Parquet) · ClickHouse"; DuckDB and Postgres keys have no suffix."""
    engine, target = split_key(key)
    base = format_label(target)
    return base if engine == "duckdb" or target == "postgres" else f"{base} · {ENGINE_LABELS[engine]}"


def read_via(key: str) -> str:
    """How the key's data is read, for the "read via" column (e.g. "DuckDB iceberg_scan")."""
    engine, target = split_key(key)
    if target == "postgres":
        return "Postgres"
    if engine == "spark":
        return "Spark " + ("iceberg" if workspaces.is_iceberg(target) else target)
    if engine == "clickhouse":
        return "ClickHouse " + ("icebergLocal" if workspaces.is_iceberg(target) else "file()")
    if workspaces.is_iceberg(target):
        return "DuckDB iceberg_scan"
    if target == "delta":
        return "DuckDB delta_scan"
    return "DuckDB"


def all_keys(engines: dict[str, Engine], table: str | None = None) -> list[str]:
    """Every readable (engine, target) key, optionally only those that have `table`."""
    keys = []
    for name, eng in engines.items():
        for t in in_order(eng.targets):
            if table is None or table in eng.targets[t]:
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


def tables_in(sql: str) -> set[str]:
    """The tables a query reads, without schema names. Empty if DuckDB can't parse it (e.g. syntax only Postgres
    has): the query then runs, and each engine reports its own error."""
    with duckdb.connect() as con:
        try:
            return con.get_table_names(sql)
        except duckdb.Error:
            return set()


def missing_copies(engines: dict[str, Engine], sql: str, keys: list[str]) -> dict[str, str]:
    """{key: reason} for the keys whose target lacks a table the query reads."""
    wanted, out = sorted(tables_in(sql)), {}
    for key in keys:
        engine, target = split_key(key)
        have = {t.lower() for t in engines[engine].targets.get(target, [])}
        lacks = [t for t in wanted if t.lower() not in have]
        if lacks:
            # A copy that exists but can't be used (out of date, files gone) has its own reason.
            known = engines[engine].problems | engines[engine].skipped
            out[key] = "; ".join(known.get(f"{target}.{t}") or f"{t} has no copy in this format"
                                 for t in lacks)
    return out


@dataclass
class TargetRun:
    """One row of a comparison: a key, its RunResult and whether it matched Postgres."""
    target: str                     # key, e.g. "parquet" or "clickhouse:parquet"
    result: RunResult
    match: bool | None = None       # vs Postgres; None for Postgres itself, errors and pairs not run
    match_msg: str = ""
    not_run: str = ""               # NOT_SUPPORTED or NO_COPY; match_msg has the reason

    @property
    def ran(self) -> bool:
        """Whether the query was sent to this target."""
        return not self.not_run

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
    """Postgres first (the reference), then each key in order. `unsupported` keys, and keys without a copy of a
    table in the query, are listed at the end, not run."""
    out = []
    missing = missing_copies(engines, sql, keys)
    keys = [k for k in keys if k not in missing]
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
    for kind, reasons in ((NO_COPY, missing), (NOT_SUPPORTED, unsupported or {})):
        for key, why in reasons.items():
            out.append(TargetRun(key, RunResult(engine=target_label(key)), match_msg=f"{kind}: {why}", not_run=kind))
    if on_progress:
        on_progress(steps, steps, "done")
    return out


@dataclass
class VerifyResult:
    """What checking one key's copy gave.

    message   what was found, without data from the table
    example   for a difference, a row from each side
    status    matched; outdated: the copy is intact, but the source changed after it was made; different;
              failed: it couldn't be checked; or waiting: not within the time limit, so try again
    position  for a replicated table, the place in Postgres's log at which both sides were compared
    version   the Iceberg version that was read there
    """
    key: str
    status: str
    message: str
    position: str = ""
    version: int | None = None
    example: str = ""

    @property
    def ok(self) -> bool:
        """Whether the copy was proven identical."""
        return self.status == MATCHED

    @property
    def symbol(self) -> str:
        """The status as one character."""
        return checks.SYMBOLS[self.status]

    @property
    def detail(self) -> str:
        """The message, with the example if there is one."""
        return f"{self.message} {self.example}".rstrip()


def verify_all(settings: Settings, engines: dict[str, Engine], table: str, keys: list[str],
               timeout_s: float = VERIFY_TIMEOUT_S) -> list[VerifyResult]:
    """Check each key's copy of `table` against the source, in two independent ways. Both must pass.

    rows     every row, all columns, compared in DuckDB (rowcheck.RowCheck), once per target
    totals   per-column totals as each engine reads the copy, against the totals Postgres computes
             itself. A source that can't run our SQL (MySQL) has them computed by DuckDB instead.

    A replicated table is first brought up to date, and compared at one moment (cdc/moment.py). `timeout_s` limits that
    part. Copies made by convert are compared with the source's data at that moment too.
    The outcome is saved (verify/checks.py).
    """
    if not keys:
        return []
    start = time.time()
    results = _verify_now(settings, engines, table, keys, timeout_s)
    try:
        checks.save(settings, table, results, start)
    except (sqlite3.Error, OSError) as e:             # the outcome itself is still good
        warnings.warn(f"The result of this check couldn't be saved: {e}", stacklevel=2)
    return results


def _verify_now(settings: Settings, engines: dict[str, Engine], table: str, keys: list[str],
                timeout_s: float) -> list[VerifyResult]:
    """verify_all without saving. The copy of each replication is compared at a moment of its own; those made by convert
    are compared along with the first."""
    from ..cdc.moment import replicated

    live = [t for t in dict.fromkeys(split_key(k)[1] for k in keys)
            if workspaces.is_iceberg(t) and replicated(workspaces.of_target(settings, t), table)]
    if not live:
        return _verify(settings, engines, table, keys)
    found = {}
    for target in live:
        together = [k for k in keys if split_key(k)[1] == target or (target == live[0] and split_key(k)[1] not in live)]
        with_target = _verify_replicated(settings, engines, table, target, together, timeout_s)
        found |= {r.key: r for r in with_target}
    return [found[k] for k in keys]


def _verify_replicated(settings: Settings, engines: dict[str, Engine], table: str, target: str, keys: list[str],
                       timeout_s: float) -> list[VerifyResult]:
    """_verify at a moment that the source and `target`, which is one replication's copy, both show."""
    from ..cdc.main import NotReady
    from ..cdc.moment import same_moment

    try:
        with same_moment(workspaces.of_target(settings, target), table, timeout_s) as moment:
            for engine in dict.fromkeys(split_key(k)[0] for k in keys if split_key(k)[1] == target):
                engines[engine].show_version(target, table, moment.metadata, moment.version)
            return _verify(settings, engines, table, keys, moment)
    except NotReady as e:
        return [VerifyResult(k, WAITING, f"Not compared: {e}. Try again, or allow more than {timeout_s:g} s.") for k in keys]
    except Exception as e:
        why = redact(str(e) or type(e).__name__, settings.dsn, settings.kind)
        failed = {k: VerifyResult(k, FAILED, f"Couldn't be compared: {why}") for k in keys}
        others = [k for k in keys if split_key(k)[1] != target]
        if others and s3.explain(e):              # S3 being away says nothing about the copies made by convert
            failed.update((r.key, r) for r in _verify(settings, engines, table, others))
        return list(failed.values())


def _verify(settings: Settings, engines: dict[str, Engine], table: str, keys: list[str], moment=None) -> list[VerifyResult]:
    """The checks of verify_all, at `moment` if there is one."""
    from ..verify.rowcheck import RowCheck, fingerprint_type
    from .compare import LIVE_QUERY_KINDS, _quote, run_lakehouse, verify_sql

    live = settings.kind in LIVE_QUERY_KINDS
    name = sources.LABELS.get(settings.kind, settings.kind)
    where = (moment.position, moment.version) if moment else ("", None)
    at = f" At log position {moment.position}." if moment else ""
    try:
        check = RowCheck(settings, table, moment, {split_key(k)[1] for k in keys})
    except Exception as e:
        why = redact(f"{type(e).__name__}: {e}", settings.dsn, settings.kind)
        return [VerifyResult(key, FAILED, f"can't read {table} from {name}: {why}", *where) for key in keys]
    out, row_results = [], {}
    with check:
        if live:
            cols = sources.columns(settings, table)
            ref = run_postgres(moment.settings if moment else settings, verify_sql(cols, _quote(table)), runs=1,
                               snapshot=moment.snapshot if moment else "")
        else:
            cols = [(c, fingerprint_type(t)) for c, t in check.columns]
            # With a target it runs on check.con itself: another session would show the source as it is now, not at the moment.
            ref = run_lakehouse(check.con, verify_sql(cols, f"{check.source} AS s"), runs=1, target="main")
        sql = verify_sql(cols, _quote(table))
        for key in keys:
            engine, target = split_key(key)
            if target not in row_results:
                row_results[target] = check.check(target)
            status, message, example = row_results[target]
            if status == MATCHED:
                r = engines[engine].run(sql, target, runs=1, engine_label=target_label(key))
                if ref.error or r.error:
                    status, message = FAILED, ref.error or r.error
                else:
                    status, message = _compare_totals(ref, r, cols, message, name if live else "", name, engine)
            elif status == OUTDATED and engine != "duckdb":
                message += f" What {ENGINE_LABELS[engine]} reads can't be checked against a source that changed."
            out.append(VerifyResult(key, status, message + at, *where, example))
    return out


def _compare_totals(ref: RunResult, found: RunResult, cols: list, rows_message: str, by: str, source: str,
                    engine: str) -> tuple[str, str]:
    """(status, message) for a copy whose rows match. `by`: the database that computed the source's totals, "" for DuckDB."""
    from .compare import weak_note

    same, message = compare(ref, found)
    if not same:
        return DIFFERENT, (f"The rows match when DuckDB reads both sides, but the totals {by or 'DuckDB'} "
                           f"computed differ from {ENGINE_LABELS[engine]}'s. {message}")
    whose = f"{by}'s own" if by else f"DuckDB's on {source}"
    # DuckDB compared every value above; for another engine, some columns rest on its totals.
    return MATCHED, (f"{rows_message}; {len(ref.columns)} totals match {whose}."
                     + (weak_note(cols) if engine != "duckdb" else ""))


def summary_rows(results: list[TargetRun]) -> list[dict]:
    """One summary row per target, fastest first (Postgres included), times in ms."""
    pg_res = results[0].result

    def ms(v):
        return round(v * 1000, 3) if v is not None else None

    rows = []
    for r in results:
        x = r.result
        if not r.ran:
            match = r.not_run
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
    return sorted(rows, key=lambda d: (d["match"] in NOT_RUN, d["median_ms"] is None, d["median_ms"] or 0))
