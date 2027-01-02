"""Fixing what the health score finds: `pg2lake maintenance --apply`.

  plan(...)   -> [Action]       what to do, from a health Report (pure, shown by --dry-run)
  apply(...)  -> ApplyResult    do it, prove the data didn't change, report before/after

Actions:
  rewrite        read the current snapshot (deletes applied), sort it, and write it back as
                 new files near the target size, optionally with a coarser partition transform
                 and a table sort order. One Iceberg transaction: spec, sort order and data
                 change together or not at all. Fixes small files, deletes, sort overlap,
                 over-partitioning and manifest sprawl in one go.
  expire         remove snapshots older than the retention (never the current one).
  remove_orphans delete data files in the table's *own* data/ folder that no snapshot uses.

Safety:
  * The rewrite writes into the table's folder in the warehouse (warehouse/<ns>/<table>/data/).
    Files elsewhere, such as the Parquet copy in out/ that Parquet and Delta also read, are never
    deleted or changed: expiring snapshots only removes metadata, and orphan removal only
    looks inside the table's own data/ folder.
  * Before and after the rewrite, the table is fingerprinted with DuckDB (a hash over every
    whole row, the row count, and per column sums, min/max, text lengths, non-null counts). If anything differs, the catalog is
    pointed back at the previous metadata.json (data, partition spec, sort order and properties
    all restored) and the new files are removed.
"""

import json
import math
import shutil
import sqlite3
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

import pyarrow as pa

from ..connection.config import Settings
from ..connection.duck import connect as connect_duckdb
from ..connection.duck import load_extension
from ..copies import date_limits
from ..copies.catalog import is_s3
from ..query.compare import RunResult, compare
from ..storage import iceberg_files
from ..verify.fingerprint import digest
from . import health

# Transform -> the next coarser one (None = unpartitioned), and roughly how many old
# partitions fold into one new partition, to estimate partition sizes before rewriting.
COARSER_TRANSFORM = {"hour": "day", "day": "month", "month": "year", "year": None, "identity": None}
FOLD = {"hour": 24, "day": 30, "month": 12}

# Parquet row groups in rewritten files. Engines parallelise a scan by row group, so PyIceberg's
# default (1M rows) leaves cores idle, while small groups compress worse. Measured on TPC-H
# orders (1.5M rows, zstd 3, DuckDB full scan): 122,880 rows 42.5 MB / 21.8 ms;
# 262,144 rows 39.0 MB / 25.6 ms; 1,048,576 rows 35.8 MB / 75.8 ms.
ROW_GROUP_ROWS = 262_144

MAINT_SCHEMA = """
CREATE TABLE IF NOT EXISTS maintenance (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    table_name  TEXT NOT NULL,
    created_at  REAL NOT NULL,
    body        TEXT NOT NULL          -- the ApplyResult as JSON
);
"""


@dataclass
class Action:
    """One step of the plan. `params` holds what apply() needs; `reason` says which check asked for it."""

    kind: str          # rewrite | expire | remove_orphans
    title: str
    reason: str
    params: dict = field(default_factory=dict)


@dataclass
class ApplyResult:
    """What --apply did, with the numbers before and after."""

    table: str
    actions: list[dict]
    before: dict                      # score, files, bytes, snapshots, manifests, partitioning, scan_seconds
    after: dict
    verified: bool                    # fingerprint identical before/after the rewrite
    verify_message: str
    rolled_back: bool = False
    seconds: float = 0.0
    created_at: float = field(default_factory=time.time)
    id: int | None = None


# ---------------------------------------------------------------- planning

def _choose_transform(facts: health.TableFacts, small: int) -> tuple[str | None, str]:
    """The partition transform to rewrite with: step to coarser transforms (month -> year ->
    none) until the estimated median partition holds at least `small` bytes."""
    col, t = facts.partition_fields[0]
    n_parts = max(1, len({f.partition for f in facts.data_files}))
    while True:
        nxt = COARSER_TRANSFORM.get(t)
        n_parts = 1 if nxt is None else max(1, math.ceil(n_parts / FOLD.get(t, n_parts)))
        t = nxt
        if t is None or facts.total_bytes / n_parts >= small:
            return t, col


def plan(facts: health.TableFacts, report: health.Report, retention_s: float = health.DEFAULT_RETENTION_S,
         now_ms: int | None = None, small_file_size: int = health.DEFAULT_SMALL_FILE,
         target_file_size: int | None = None) -> list[Action]:
    """What to do about a report. Pure, so --dry-run shows exactly what --apply would do."""
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    checks = {c.key: c for c in report.checks}
    actions: list[Action] = []

    reasons = [c.title for k, c in checks.items()
               if k in ("small_files", "deletes", "sort", "partitions", "manifests") and c.status != "ok"]
    if reasons and facts.data_files:
        params: dict = {"target_file_size": target_file_size or facts.target_file_size}
        desc = [f"files near {health._mb(params['target_file_size'])}"]
        if facts.partition_fields and checks["partitions"].status != "ok":
            new, col = _choose_transform(facts, small_file_size)
            params["partition"] = {"column": col, "from": facts.partition_fields[0][1], "to": new}
            desc.append(f"partitioning {facts.partition_fields[0][1]}({col}) → {f'{new}({col})' if new else 'none'}")
        sort = checks["sort"].details.get("key") or (facts.sort_keys[:1] or [None])[0] or \
            (facts.partition_fields[0][0] if facts.partition_fields else None)
        if sort:
            params["sort_by"] = sort
            desc.append(f"sorted by {sort}")
        if facts.delete_files:
            desc.append(f"{len(facts.delete_files)} delete files applied")
        actions.append(Action("rewrite", "Rewrite data: " + ", ".join(desc), ", ".join(reasons), params))

    cutoff = now_ms - retention_s * 1000
    old = [sid for sid, ts in facts.snapshots if sid != facts.current_snapshot_id and ts < cutoff]
    if old or actions:
        # After a rewrite, the snapshots before it are old by definition; with retention they stay a while.
        # The cutoff is taken when the step runs, so retention 0 also expires the snapshots
        # the rewrite itself just replaced.
        actions.append(Action("expire", f"Expire snapshots older than {retention_s / 86400:g} days",
                              checks["snapshots"].summary, {"retention_s": retention_s}))
        actions.append(Action("remove_orphans", "Remove the table's own unreferenced files (data/ and metadata/)",
                              "files no remaining snapshot uses", {}))
    return actions


# ---------------------------------------------------------------- fingerprint

def _fingerprint_sql(schema: pa.Schema, source: str) -> str:
    """One row summarising the table: a hash over every whole row (rowcheck.digest), which is the proof,
    and totals per column, which name the column when something differs."""
    def q_as(prefix, name):
        return '"' + (prefix + name).replace('"', '""') + '"'

    names = ['"' + f.name.replace('"', '""') + '"' for f in schema]
    parts = ["COUNT(*) AS row_count"]
    for f in schema:
        q = '"' + f.name.replace('"', '""') + '"'
        t = f.type
        if pa.types.is_integer(t) or pa.types.is_decimal(t) or pa.types.is_floating(t):
            parts.append(f"SUM({q}) AS {q_as('sum_', f.name)}")
        elif pa.types.is_temporal(t):
            parts += [f"MIN({q}) AS {q_as('min_', f.name)}", f"MAX({q}) AS {q_as('max_', f.name)}"]
        elif pa.types.is_string(t) or pa.types.is_large_string(t):
            parts.append(f"SUM(LENGTH({q})) AS {q_as('len_', f.name)}")
        parts.append(f"COUNT({q}) AS {q_as('nonnull_', f.name)}")
    parts.append(f"{digest(names)} AS all_rows")
    return f"SELECT {', '.join(parts)} FROM {source}"


def fingerprint(metadata_location: str, schema: pa.Schema) -> tuple[RunResult, float]:
    """Fingerprint an Iceberg table version with DuckDB; also returns the seconds the full scan took."""
    con = connect_duckdb()
    load_extension(con, "iceberg")
    sql = _fingerprint_sql(schema, f"iceberg_scan('{iceberg_files.let_read(con, metadata_location)}')")
    start = time.perf_counter()
    cur = con.execute(sql)
    rows = cur.fetchall()
    seconds = time.perf_counter() - start
    res = RunResult(engine="DuckDB", columns=[d[0] for d in cur.description], rows=rows, times=[seconds])
    con.close()
    return res, seconds


# ---------------------------------------------------------------- applying

def _state(tbl, report: health.Report, facts: health.TableFacts, scan_seconds: float | None) -> dict:
    return {
        "score": report.score,
        "files": len(facts.data_files),
        "bytes": facts.total_bytes,
        "delete_files": len(facts.delete_files),
        "snapshots": len(facts.snapshots),
        "manifests": len(facts.manifests),
        "partitioning": ", ".join(f"{t}({c})" for c, t in facts.partition_fields) or "none",
        "sort_order": ", ".join(facts.sort_keys) or "none",
        "scan_seconds": scan_seconds,
        "metadata_location": tbl.metadata_location,
        "checks": {c.key: {"penalty": round(c.penalty, 2), "weight": c.weight, "status": c.status,
                           "summary": c.summary} for c in report.checks},
    }


def _data_dir(tbl) -> Path:
    """The data/ folder of a table on this computer."""
    return Path(iceberg_files.plain(tbl.location())) / "data"


def _rewrite(tbl, params: dict) -> None:
    """Sort the current snapshot's rows and overwrite the table with them, in one transaction."""
    from pyiceberg.transforms import DayTransform, HourTransform, IdentityTransform, MonthTransform, YearTransform

    transforms = {"year": YearTransform, "month": MonthTransform, "day": DayTransform, "hour": HourTransform,
                  "identity": IdentityTransform}
    data = tbl.scan().to_arrow()     # current snapshot, delete files applied
    keys = []
    part = params.get("partition")
    if part:
        keys.append(part["column"])
    elif tbl.spec().fields:
        keys += [tbl.schema().find_column_name(f.source_id) for f in tbl.spec().fields]
    if params.get("sort_by") and params["sort_by"] not in keys:
        # First, or the partition's column would scatter it: PyIceberg divides the rows over the partitions itself, in this order.
        keys.insert(0, params["sort_by"])
    if keys:
        data = data.sort_by([(k, "ascending") for k in keys])
    with tbl.transaction() as tx:
        if part:
            with tx.update_spec() as us:
                for f in tbl.spec().fields:
                    us.remove_field(f.name)
                if part["to"]:
                    us.add_field(part["column"], transforms[part["to"]](), f"{part['column']}_{part['to']}")
        if params.get("sort_by"):
            with tx.update_sort_order() as so:
                so.asc(params["sort_by"], IdentityTransform())
        tx.set_properties({
            "write.target-file-size-bytes": str(int(params["target_file_size"])),
            "write.parquet.row-group-limit": str(ROW_GROUP_ROWS),        # see ROW_GROUP_ROWS
            "write.parquet.compression-codec": "zstd",
            "write.parquet.compression-level": "3",
        })
        # Only for the files written here: the table's own settings are the same afterwards.
        for_dates = date_limits.without_ends(date_limits.in_rows(data))
        before = {name: tbl.properties[name] for name in for_dates if name in tbl.properties}
        if for_dates:
            tx.set_properties(for_dates)
        tx.overwrite(data)
        if for_dates:
            tx.remove_properties(*for_dates)
            tx.set_properties(before)


def _referenced(tbl) -> set[str]:
    """Paths of every data and delete file any remaining snapshot uses."""
    if not tbl.metadata.snapshots:
        return set()
    return {iceberg_files.plain(p) for p in tbl.inspect.all_files().column("file_path").to_pylist()}


def _remove_orphans(tbl) -> tuple[int, int]:
    """Delete the table's own files that nothing references any more. Returns (files, bytes).

    Looks only inside the table's own folder: data/ (files a rewrite wrote) and
    metadata/ (manifests and manifest lists of expired snapshots). The current metadata.json
    and every one in its log are kept. Files elsewhere, such as the shared Parquet copy in out/,
    are never touched.
    """
    from ..copies.tableformats import iceberg_metadata_refs

    own = f"{tbl.location()}/data"
    metadata = tbl.metadata_location.rpartition("/")[0]
    n = size = 0
    for folder, keep in ((own, _referenced(tbl)), (metadata, iceberg_metadata_refs(tbl))):
        there = iceberg_files.listing(folder)
        # Never delete by a listing that doesn't show what must be there: its paths may be written differently.
        inside = {p for p in keep if p.startswith(f"{iceberg_files.plain(folder)}/")}
        if there and inside and not inside & set(there):
            raise RuntimeError(f"None of the files {tbl.name()[-1]} uses were found in {folder}, so nothing was deleted")
        unused = sorted(set(there) - keep)
        iceberg_files.remove(folder, unused)
        n, size = n + len(unused), size + sum(there[p] for p in unused)
    root = _data_dir(tbl)
    if not is_s3(own) and root.exists():
        for d in sorted((d for d in root.rglob("*") if d.is_dir()), key=lambda d: -len(d.parts)):
            if not any(d.iterdir()):
                d.rmdir()
    return n, size


def _restore(catalog, ident, metadata_location: str) -> None:
    """Point the catalog back at an earlier metadata.json: an exact undo of everything after it."""
    catalog.drop_table(ident)                       # SQL catalog: drops the pointer, keeps every file
    catalog.register_table(ident, metadata_location)


def apply(settings: Settings, table: str, actions: list[Action], small_file_size: int = health.DEFAULT_SMALL_FILE,
          retention_s: float = health.DEFAULT_RETENTION_S, sort_key: str | None = None) -> ApplyResult:
    """Run the planned actions on `table`, verify the data is unchanged, and record the result."""
    from ..cdc.state import Busy, being_read, lock

    # A CDC run commits to the same table, and orphan removal would delete the files it is writing.
    with lock(settings.warehouse):
        if being_read(settings.warehouse):
            raise Busy("`verify` is reading the replicated tables, and this could delete files it needs; try again when it "
                       "has finished")
        return _apply(settings, table, actions, small_file_size, retention_s, sort_key)


def _apply(settings: Settings, table: str, actions: list[Action], small_file_size: int, retention_s: float,
           sort_key: str | None) -> ApplyResult:
    from ..copies.lakehouse import get_catalog

    start = time.perf_counter()
    catalog = get_catalog(settings)
    ident = (settings.namespace, table)
    tbl = catalog.load_table(ident)
    schema = tbl.schema().as_arrow()

    def diagnose(t):
        f = health.gather(t, name=table)
        return f, health.diagnose(f, sort_key=sort_key, small_file_size=small_file_size, retention_s=retention_s)

    facts0, rep0 = diagnose(tbl)
    fp0, scan0 = fingerprint(tbl.metadata_location, schema) if tbl.current_snapshot() else (None, None)
    before = _state(tbl, rep0, facts0, scan0)
    done: list[dict] = []
    verified, message, rolled_back = True, "no data rewritten", False

    for a in actions:
        if a.kind == "rewrite":
            old_meta = tbl.metadata_location
            _rewrite(tbl, a.params)
            tbl = catalog.load_table(ident)
            fp1, _ = fingerprint(tbl.metadata_location, schema)
            verified, message = compare(fp0, fp1)
            if not verified:
                _restore(catalog, ident, old_meta)
                tbl = catalog.load_table(ident)
                _remove_orphans(tbl)                 # the files the failed rewrite wrote
                rolled_back = True
                done.append({**asdict(a), "result": f"rolled back: {message}"})
                break
            done.append({**asdict(a), "result": "data identical before and after (fingerprint)"})
        elif a.kind == "expire":
            in_use = {ref.snapshot_id for ref in tbl.metadata.refs.values()}      # current, and tagged ones
            ids = [s.snapshot_id for s in tbl.metadata.snapshots
                   if s.snapshot_id not in in_use
                   and s.timestamp_ms <= time.time() * 1000 - a.params["retention_s"] * 1000]
            if ids:
                tbl.maintenance.expire_snapshots().by_ids(ids).commit()
                tbl = catalog.load_table(ident)
            done.append({**asdict(a), "result": f"{len(ids)} snapshots expired"})
        elif a.kind == "remove_orphans":
            n, size = _remove_orphans(tbl)
            done.append({**asdict(a), "result": f"{n} files removed ({health._mb(size)})"})

    facts1, rep1 = diagnose(tbl)
    _, scan1 = fingerprint(tbl.metadata_location, schema) if tbl.current_snapshot() else (None, None)
    result = ApplyResult(
        table=table, actions=done, before=before, after=_state(tbl, rep1, facts1, scan1),
        verified=verified, verify_message=message, rolled_back=rolled_back,
        seconds=round(time.perf_counter() - start, 2),
    )
    return _record(settings.warehouse, result)


def _record(warehouse: Path, r: ApplyResult) -> ApplyResult:
    with sqlite3.connect(warehouse / "pg2lake.db") as con:
        con.executescript(MAINT_SCHEMA)
        body = asdict(r)
        body.pop("id")
        r.id = con.execute("INSERT INTO maintenance (table_name, created_at, body) VALUES (?, ?, ?)",
                           (r.table, r.created_at, json.dumps(body, default=str))).lastrowid
    return r


def history(warehouse: Path, table: str | None = None) -> list[ApplyResult]:
    """Every --apply run, newest first, optionally for one table."""
    db = warehouse / "pg2lake.db"
    if not db.exists():
        return []
    with sqlite3.connect(db) as con:
        con.executescript(MAINT_SCHEMA)
        sql, args = "SELECT id, body FROM maintenance", []
        if table:
            sql, args = sql + " WHERE table_name = ?", [table]
        rows = con.execute(sql + " ORDER BY id DESC", args).fetchall()
    return [ApplyResult(**json.loads(body), id=i) for i, body in rows]


def clear_table_data(table_location: str) -> None:
    """Remove a table's own data/ folder (files pg2lake wrote there by rewriting). Used when the
    table is registered again from the Parquet copy, which makes those files unreachable."""
    d = Path(table_location.removeprefix("file://")) / "data"
    if d.is_dir():
        shutil.rmtree(d)
