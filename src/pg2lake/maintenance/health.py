"""Table health: a 0-100 health score for an Iceberg table, plus what to do about it.

Everything here reads Iceberg *metadata* only (manifests, snapshots, per-file
column bounds); no data files are opened.

Two steps, kept apart so the scoring can be tested with hand-made facts:
  gather(table)    -> TableFacts   (PyIceberg metadata -> plain Python)
  diagnose(facts)  -> Report       (pure: checks, penalties, recommendations)

Checks and their weights (points lost at worst; they add up to 100):
  small files   30  files that compaction could merge away
  deletes       20  delete files every reader has to apply
  sort quality  20  min/max overlap between files on the sort key (pruning)
  partitions    15  partitions too small to ever hold a healthy file, or skewed
  snapshots     10  snapshots past retention that expiry would remove
  manifests      5  many small manifests that slow down planning
"""

import bisect
import math
import time
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass, field
from typing import Any

MB = 1024 * 1024

DEFAULT_SMALL_FILE = 16 * MB      # a data file under this is "small"
DEFAULT_TARGET_FILE = 256 * MB    # same default as `pg2lake export`
DEFAULT_RETENTION_S = 5 * 86400   # Iceberg's default history.expire.max-snapshot-age-ms
MANIFEST_TARGET = 8 * MB          # Iceberg's default commit.manifest.target-size-bytes
MANIFEST_MIN_FOR_PENALTY = 20     # fewer manifests than this never matter in practice

WEIGHTS = {
    "small_files": 30,
    "deletes": 20,
    "sort": 20,
    "partitions": 15,
    "snapshots": 10,
    "manifests": 5,
}

# Suggested next-coarser partition transform when partitions come out too small.
COARSER = {"day": "month", "month": "year", "hour": "day", "year": "no partitioning (or a coarser column)"}


# ---------------------------------------------------------------- facts

@dataclass
class DataFile:
    """One data file from the manifests: size, rows, partition key and per-column (min, max)."""
    path: str
    partition: tuple            # hashable partition key, e.g. (("l_shipdate_year", 22),)
    size: int
    records: int
    bounds: dict[str, tuple[Any, Any]] = field(default_factory=dict)  # column -> (lower, upper)
    spec_id: int = 0            # the table's partitioning when the file was written


@dataclass
class DeleteFile:
    """One delete file (position or equality deletes) that readers must apply to the data."""
    path: str
    content: int                # 1 = position deletes, 2 = equality deletes
    size: int
    records: int


@dataclass
class TableFacts:
    """Everything the checks need about a table, as plain Python (no PyIceberg objects).

    Built by gather() from real metadata, or by hand in tests to try exact scenarios.
    """
    table: str
    data_files: list[DataFile]
    delete_files: list[DeleteFile]
    snapshots: list[tuple[int, int]]            # (snapshot_id, timestamp_ms)
    current_snapshot_id: int | None
    manifests: list[tuple[int, int]]            # (content, length in bytes), current snapshot
    partition_fields: list[tuple[str, str]]     # (source column, transform), e.g. ("l_shipdate", "year")
    sort_keys: list[str]                        # columns of the table's Iceberg sort order
    target_file_size: int = DEFAULT_TARGET_FILE

    @property
    def total_bytes(self) -> int:
        """Bytes of all data files."""
        return sum(f.size for f in self.data_files)

    @property
    def total_records(self) -> int:
        """Rows in all data files (before deletes are applied)."""
        return sum(f.records for f in self.data_files)


def gather(tbl, name: str | None = None) -> TableFacts:
    """Read everything the checks need from a PyIceberg table's metadata."""
    schema = tbl.schema()
    spec = tbl.spec()
    partition_fields = [(schema.find_column_name(f.source_id), str(f.transform)) for f in spec.fields]
    sort_keys = [schema.find_column_name(f.source_id) for f in tbl.sort_order().fields]

    data_files: list[DataFile] = []
    delete_files: list[DeleteFile] = []
    if tbl.current_snapshot() is not None:
        files = tbl.inspect.files().to_pylist()
        for f in files:
            if f["content"] == 0:
                bounds = {}
                for col, m in (f.get("readable_metrics") or {}).items():
                    if m and m.get("lower_bound") is not None and m.get("upper_bound") is not None:
                        bounds[col] = (m["lower_bound"], m["upper_bound"])
                data_files.append(DataFile(
                    path=f["file_path"],
                    partition=tuple(sorted((f["partition"] or {}).items())),
                    size=f["file_size_in_bytes"],
                    records=f["record_count"],
                    bounds=bounds,
                    spec_id=f["spec_id"],
                ))
            else:
                delete_files.append(DeleteFile(f["file_path"], f["content"], f["file_size_in_bytes"], f["record_count"]))
        manifests = [(m["content"], m["length"]) for m in tbl.inspect.manifests().to_pylist()]
    else:
        manifests = []

    target = int(tbl.properties.get("write.target-file-size-bytes", DEFAULT_TARGET_FILE))
    current = tbl.current_snapshot()
    return TableFacts(
        table=name or ".".join(tbl.name()),
        data_files=data_files,
        delete_files=delete_files,
        snapshots=[(s.snapshot_id, s.timestamp_ms) for s in tbl.metadata.snapshots],
        current_snapshot_id=current.snapshot_id if current else None,
        manifests=manifests,
        partition_fields=partition_fields,
        sort_keys=sort_keys,
        target_file_size=target,
    )


# ---------------------------------------------------------------- report

@dataclass
class Check:
    """Result of one check: points lost out of its weight, a one-line summary, an optional fix.

    A check with weight 0 is informational (e.g. sort quality when no sort key is known) and
    doesn't count towards the score.
    """
    key: str
    title: str
    weight: int
    penalty: float                 # points lost, 0..weight
    summary: str
    recommendation: str | None = None
    details: dict = field(default_factory=dict)

    @property
    def status(self) -> str:
        """ok (lost < 10% of its weight), warn (< 50%), or bad."""
        if self.weight == 0 or self.penalty < 0.1 * self.weight:
            return "ok"
        return "warn" if self.penalty < 0.5 * self.weight else "bad"


@dataclass
class Report:
    """The verdict on one table: score 0-100, every check, and overview numbers."""
    table: str
    score: int
    checks: list[Check]
    overview: dict

    @property
    def recommendations(self) -> list[str]:
        """The fixes of checks that aren't ok, most points lost first."""
        ranked = sorted((c for c in self.checks if c.recommendation and c.status != "ok"),
                        key=lambda c: -c.penalty)
        return [c.recommendation for c in ranked]

    def to_dict(self) -> dict:
        """JSON-ready dict (for `pg2lake maintenance --json`), with each check's status and the recommendations."""
        d = asdict(self)
        for c, cd in zip(self.checks, d["checks"]):
            cd["status"] = c.status
        d["recommendations"] = self.recommendations
        return d


def _quantile(values: list[float], q: float) -> float:
    """Linear-interpolated quantile of `values` (q in 0..1); 0 for an empty list."""
    s = sorted(values)
    if not s:
        return 0
    i = (len(s) - 1) * q
    lo, hi = math.floor(i), math.ceil(i)
    return s[lo] + (s[hi] - s[lo]) * (i - lo)


def _mb(n: float) -> str:
    """Bytes as "12.3 MB"."""
    return f"{n / MB:,.1f} MB"


def overlap(ranges: list[tuple[Any, Any]]) -> dict:
    """How much file min/max ranges overlap on one column.

    For each file, count the other files whose range *strictly* overlaps it
    (sharing only an endpoint does not count: a sorted export can split one value
    across two neighbouring files). Returns
      depth      1 + average overlap count: files a point lookup typically has to read
      fraction   average overlap count / (n - 1): 0 = perfectly clustered, 1 = every file overlaps every other
    Runs in O(n log n).
    """
    n = len(ranges)
    if n < 2:
        return {"files": n, "depth": float(n), "fraction": 0.0}
    los = sorted(lo for lo, _ in ranges)
    his = sorted(hi for _, hi in ranges)
    points = Counter(lo for lo, hi in ranges if lo == hi)
    total = 0
    for lo, hi in ranges:
        # j overlaps i  <=>  lo_j < hi_i and hi_j > lo_i.  Count the complement A ∪ B:
        a = n - bisect.bisect_left(los, hi)    # A: lo_j >= hi_i
        b = bisect.bisect_right(his, lo)       # B: hi_j <= lo_i
        if lo < hi:
            others = n - a - b - 1             # A, B disjoint; the file itself is in neither
        else:
            # Single-value file: A ∩ B = files that are exactly this value (itself included).
            others = n - a - b + points[lo]
        total += others
    avg = total / n
    return {"files": n, "depth": 1 + avg, "fraction": avg / (n - 1)}


def _check_small_files(facts: TableFacts, small: int) -> Check:
    """Small files (30 points): small files the table doesn't need, wherever the cause is.

    Two counts of excess files; only small files (under `small`) count as excess, because
    three 100 MB files are fine even if one 300 MB file is possible:

      mergeable   per partition: files above bytes / target file size (at least 1).
                  Compaction alone removes these.
      excess      table-wide: files above the table's bytes / target file size.
                  This also counts one-small-file-per-partition tables (84 monthly files
                  of 0.5 MB, when 1 file would hold everything). Compaction can't fix those;
                  a coarser partition transform can.

    The penalty follows `excess`, so tiny partitions cost points here too: before, they
    lost points only in the partition check, and such a table still scored 90. Half the files
    being excess loses every point.
    """
    w = WEIGHTS["small_files"]
    files = facts.data_files
    if not files:
        return Check("small_files", "Small files", w, 0, "no data files")
    by_part: dict[tuple, list[DataFile]] = defaultdict(list)
    for f in files:
        by_part[f.partition].append(f)
    mergeable = 0
    for part_files in by_part.values():
        ideal = max(1, math.ceil(sum(f.size for f in part_files) / facts.target_file_size))
        n_small = sum(f.size < small for f in part_files)
        mergeable += min(max(0, len(part_files) - ideal), n_small)
    sizes = [f.size for f in files]
    n_small = sum(s < small for s in sizes)
    table_ideal = max(1, math.ceil(sum(sizes) / facts.target_file_size))
    excess = max(mergeable, min(max(0, len(files) - table_ideal), n_small))
    from_partitioning = excess - mergeable           # removable only by coarser partitioning
    share_small = n_small / len(sizes)
    penalty = w * min(1.0, excess / len(files) / 0.5)  # half the files redundant = worst
    details = {
        "files": len(files),
        "small_files": n_small,
        "share_small": share_small,
        "mergeable_files": mergeable,
        "excess_files": excess,
        "excess_from_partitioning": from_partitioning,
        "ideal_files": table_ideal,
        "min_size": min(sizes), "median_size": _quantile(sizes, 0.5), "max_size": max(sizes),
        "small_threshold": small, "target_size": facts.target_file_size,
    }
    summary = (f"{len(files)} files, median {_mb(details['median_size'])}, "
               f"{share_small:.0%} under {_mb(small)}; {excess} more than the data needs")
    if from_partitioning:
        summary += f" ({from_partitioning} only because partitions are too small)"
    rec = None
    if mergeable and from_partitioning:
        rec = (f"Compact toward {_mb(facts.target_file_size)} files (removes ~{mergeable}), and use a coarser "
               f"partitioning to remove ~{from_partitioning} more (see Partitioning).")
    elif mergeable:
        rec = (f"Compact: rewrite small files toward {_mb(facts.target_file_size)} per partition "
               f"(removes ~{mergeable} of {len(files)} files).")
    elif from_partitioning:
        rec = (f"Repartition more coarsely: {len(files)} small files hold {_mb(sum(sizes))}, "
               f"which fits in ~{table_ideal}. Compaction alone can't merge across partitions.")
    return Check("small_files", "Small files", w, penalty, summary, rec, details)


def _check_deletes(facts: TableFacts) -> Check:
    """Delete files (20 points): row deletes that every reader must merge in until compaction.

    Worst case: 10% of rows deleted but not yet removed, or one delete file per data file.
    """
    w = WEIGHTS["deletes"]
    n_del = len(facts.delete_files)
    if n_del == 0:
        return Check("deletes", "Delete files", w, 0, "no delete files")
    del_records = sum(d.records for d in facts.delete_files)
    record_ratio = del_records / max(facts.total_records, 1)
    file_ratio = n_del / max(len(facts.data_files), 1)
    # 10% of rows deleted-but-not-removed, or one delete file per data file, is worst.
    penalty = w * min(1.0, max(record_ratio / 0.10, file_ratio / 1.0))
    details = {
        "delete_files": n_del,
        "position_delete_files": sum(d.content == 1 for d in facts.delete_files),
        "equality_delete_files": sum(d.content == 2 for d in facts.delete_files),
        "delete_records": del_records,
        "delete_record_ratio": record_ratio,
    }
    summary = f"{n_del} delete files with {del_records:,} deletes ({record_ratio:.1%} of data rows)"
    rec = "Compact to apply deletes: rewrite affected data files so readers stop merging delete files."
    return Check("deletes", "Delete files", w, penalty, summary, rec, details)


def _sortable_columns(facts: TableFacts) -> list[str]:
    """Columns that have min/max bounds in at least one data file."""
    cols = set()
    for f in facts.data_files:
        cols.update(f.bounds)
    return sorted(cols)


def _check_sort(facts: TableFacts, sort_key: str | None) -> Check:
    """Sort quality (20 points): how many files a point lookup on the sort key must read.

    The key is, in order: --sort-key, the table's Iceberg sort order, the first partition
    column. Without one, the check is informational and lists the best-clustered columns.
    Points lost = weight x overlap fraction (see overlap()).
    """
    w = WEIGHTS["sort"]
    title = "Sort quality"
    if len(facts.data_files) < 2:
        return Check("sort", title, w, 0, "fewer than 2 files; nothing to overlap")

    per_col = {}
    for col in _sortable_columns(facts):
        ranges = [f.bounds[col] for f in facts.data_files if col in f.bounds]
        try:
            per_col[col] = overlap(ranges)
        except TypeError:  # bounds that don't compare (shouldn't happen within one column)
            continue
    best = sorted(per_col.items(), key=lambda kv: kv[1]["fraction"])[:3]
    details = {"columns": per_col, "best_clustered": [c for c, _ in best]}

    if sort_key:
        keys, source = [sort_key], "given"
    elif facts.sort_keys:
        keys, source = facts.sort_keys[:1], "table sort order"
    elif facts.partition_fields:
        keys, source = [facts.partition_fields[0][0]], "partition column"
    else:
        hint = ", ".join(f"{c} ({m['depth']:.1f} files/lookup)" for c, m in best)
        return Check("sort", title, 0, 0,
                     f"no sort key known; best clustered: {hint}. Pass --sort-key to score one.", None, details)

    key = keys[0]
    if key not in per_col:
        return Check("sort", title, 0, 0, f"no min/max stats for {key!r}; can't judge clustering", None, details)
    m = per_col[key]
    details.update({"key": key, "key_source": source, **{f"key_{k}": v for k, v in m.items()}})
    penalty = w * m["fraction"]
    summary = (f"{key} ({source}): a point lookup reads ~{m['depth']:.1f} of {m['files']} files "
               f"(overlap {m['fraction']:.0%})")
    rec = None
    if m["fraction"] >= 0.1:
        rec = f"Sort by {key} when writing/compacting so files cover disjoint {key} ranges (better file pruning)."
    return Check("sort", title, w, penalty, summary, rec, details)


def _check_partitions(facts: TableFacts, small: int) -> Check:
    """Partitioning (15 points): partitions too small to ever hold a healthy file, or skewed.

    70% of the penalty is the share of partitions under `small` bytes (compaction can't
    fix those: each is at least one small file); 30% is skew, the largest partition vs the
    median, from 10x (no penalty) to 100x (full).
    """
    w = WEIGHTS["partitions"]
    title = "Partitioning"
    if not facts.partition_fields:
        return Check("partitions", title, w, 0, "unpartitioned")
    sizes: dict[tuple, int] = defaultdict(int)
    for f in facts.data_files:
        sizes[f.partition] += f.size
    if len(sizes) < 2:
        return Check("partitions", title, w, 0, f"{len(sizes)} partition")
    vals = list(sizes.values())
    median = _quantile(vals, 0.5)
    tiny_share = sum(v < small for v in vals) / len(vals)
    skew = max(vals) / median if median else float("inf")
    # Tiny partitions can't be fixed by compaction: each one is at least one small file.
    penalty = w * (0.7 * tiny_share + 0.3 * min(1.0, max(0.0, (skew - 10) / 90)))
    col, transform = facts.partition_fields[0]
    details = {"partitions": len(vals), "median_bytes": median, "min_bytes": min(vals), "max_bytes": max(vals),
               "tiny_share": tiny_share, "skew": skew, "spec": [f"{t}({c})" for c, t in facts.partition_fields]}
    summary = (f"{len(vals)} partitions of {transform}({col}), median {_mb(median)}, "
               f"{tiny_share:.0%} under {_mb(small)}, largest/median {skew:.1f}×")
    rec = None
    if tiny_share >= 0.5:
        rec = (f"Over-partitioned: most partitions are under {_mb(small)}. "
               f"Use a coarser transform: {transform}({col}) → {COARSER.get(transform, 'a coarser transform')}.")
    elif skew > 10:
        rec = f"Skewed partitions (largest is {skew:.0f}× the median): consider a different or finer partition column."
    return Check("partitions", title, w, penalty, summary, rec, details)


def _check_snapshots(facts: TableFacts, retention_s: float, now_ms: int) -> Check:
    """Snapshots (10 points): snapshots past retention that expiry would remove (20+ loses all)."""
    w = WEIGHTS["snapshots"]
    n = len(facts.snapshots)
    cutoff = now_ms - retention_s * 1000
    expirable = [s for s in facts.snapshots if s[0] != facts.current_snapshot_id and s[1] < cutoff]
    penalty = w * min(1.0, len(expirable) / 20)
    oldest_age_d = (now_ms - min(t for _, t in facts.snapshots)) / 86400_000 if n else 0
    details = {"snapshots": n, "expirable": len(expirable), "oldest_age_days": oldest_age_d,
               "retention_days": retention_s / 86400}
    summary = (f"{n} snapshots, oldest {oldest_age_d:.1f} days; {len(expirable)} older than "
               f"{retention_s / 86400:g} days")
    rec = (f"Expire {len(expirable)} snapshots older than {retention_s / 86400:g} days "
           f"(then delete the files only they reference).") if expirable else None
    return Check("snapshots", "Snapshots", w, penalty, summary, rec, details)


def _check_manifests(facts: TableFacts) -> Check:
    """Manifests (5 points): more manifests than their total size needs slows query planning.

    Tables with fewer than MANIFEST_MIN_FOR_PENALTY manifests are never penalised.
    """
    w = WEIGHTS["manifests"]
    n = len(facts.manifests)
    if n == 0:
        return Check("manifests", "Manifests", w, 0, "no manifests")
    total = sum(length for _, length in facts.manifests)
    ideal = max(1, math.ceil(total / MANIFEST_TARGET))
    excess = n - ideal
    penalty = w * min(1.0, excess / n / 0.5) if n >= MANIFEST_MIN_FOR_PENALTY else 0
    details = {"manifests": n, "total_bytes": total, "avg_bytes": total / n, "ideal": ideal}
    summary = f"{n} manifests, avg {total / n / 1024:,.1f} KB (≈{ideal} would do)"
    rec = f"Rewrite manifests: {n} → ~{ideal} for faster query planning." if penalty else None
    return Check("manifests", "Manifests", w, penalty, summary, rec, details)


def diagnose(
    facts: TableFacts,
    sort_key: str | None = None,
    small_file_size: int = DEFAULT_SMALL_FILE,
    retention_s: float = DEFAULT_RETENTION_S,
    now_ms: int | None = None,
) -> Report:
    """Run every check on `facts` and score the table: 100 minus the points lost, rounded.

    Pure: no I/O, and `now_ms` can be fixed, so tests get the same answer every time.
    sort_key overrides the table's sort order for the sort check; small_file_size and
    retention_s set what counts as a small file and an expirable snapshot.
    """
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    checks = [
        _check_small_files(facts, small_file_size),
        _check_deletes(facts),
        _check_sort(facts, sort_key),
        _check_partitions(facts, small_file_size),
        _check_snapshots(facts, retention_s, now_ms),
        _check_manifests(facts),
    ]
    # Checks that couldn't be judged (weight 0) don't count; rescale the rest to 100.
    possible = sum(c.weight for c in checks)
    lost = sum(c.penalty for c in checks)
    score = round(100 * (1 - lost / possible)) if possible else 100
    overview = {
        "rows": facts.total_records,
        "data_files": len(facts.data_files),
        "bytes": facts.total_bytes,
        "partitioning": ", ".join(f"{t}({c})" for c, t in facts.partition_fields) or "unpartitioned",
        "sort_order": ", ".join(facts.sort_keys) or "none",
    }
    return Report(facts.table, score, checks, overview)


def parse_size(text: str) -> int:
    """'16MB' -> bytes. Accepts B, KB, MB, GB (powers of 1024)."""
    t = text.strip().upper().replace(" ", "")
    for unit, mult in (("GB", 1024**3), ("MB", MB), ("KB", 1024), ("B", 1)):
        if t.endswith(unit):
            return int(float(t[: -len(unit)]) * mult)
    return int(t)


def parse_duration(text: str) -> float:
    """'5d', '12h', '30m', '0' -> seconds."""
    t = text.strip().lower()
    for unit, mult in (("d", 86400), ("h", 3600), ("m", 60), ("s", 1)):
        if t.endswith(unit):
            return float(t[:-1]) * mult
    return float(t)
