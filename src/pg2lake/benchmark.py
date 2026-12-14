"""Benchmarks: a set of queries on every engine x target, plus storage, saved as one record.

A benchmark is everything needed to tell the story of one machine at one moment:

  environment   machine, library versions, Postgres version, git commit
  storage       per table x format: rows, data files and bytes, metadata, write time, vs Postgres
  queries       per query x engine x target: median / min / p95 / first run, match vs Postgres

`run()` produces it, `save()` keeps it in the pg2lake catalog (table `benchmarks`, as JSON, so
history survives), and the export functions turn it into CSV, markdown and JSON files:

  pg2lake bench --runs 5        ->  benchmarks/<timestamp>/{report.md, queries.csv, storage.csv, benchmark.json}

The Compare tab reads the same saved records.
"""

import csv
import io
import json
import os
import platform
import sqlite3
import subprocess
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

from . import catalog
from .config import Settings
from .engines import ENGINE_LABELS, Engine
from .formats import FORMATS
from .runner import all_keys, run_all, split_key, summary_rows, target_label, unsupported_keys

BENCH_SCHEMA = """
CREATE TABLE IF NOT EXISTS benchmarks (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at  REAL NOT NULL,
    label       TEXT NOT NULL,
    body        TEXT NOT NULL          -- the Benchmark as JSON
);
"""

# Column order of the query CSV, and of each row in Benchmark.queries.
QUERY_FIELDS = ["query", "key", "engine", "format", "target", "read_via", "match", "median_ms", "min_ms",
                "p95_ms", "first_ms", "rows", "vs_postgres", "runs_ms", "error"]
STORAGE_FIELDS = ["table", "format", "label", "kind", "rows", "data_files", "data_bytes", "avg_file_bytes",
                  "metadata_files", "metadata_bytes", "write_seconds", "smaller_than_postgres", "options"]


@dataclass
class Benchmark:
    """One saved benchmark. Plain lists of dicts, so it round-trips through JSON unchanged."""

    label: str
    runs: int
    warmup: bool
    environment: dict
    storage: list[dict]
    queries: list[dict]
    sql: dict[str, str] = field(default_factory=dict)   # query name -> SQL text
    created_at: float = field(default_factory=time.time)
    seconds: float = 0.0                                 # wall time of the whole run
    id: int | None = None

    @property
    def mismatches(self) -> list[dict]:
        """Query rows that differ from Postgres or failed (not supported pairs don't count)."""
        return [q for q in self.queries if q["match"] in ("no", "error")]


# ---------------------------------------------------------------- collecting

def _version(module: str) -> str | None:
    try:
        return __import__(module).__version__
    except Exception:
        return None


def environment(settings: Settings, engines: dict[str, Engine]) -> dict:
    """Where and with what the numbers were measured, so a reader can judge them."""
    from . import pg

    env = {
        "machine": platform.machine(),
        "system": f"{platform.system()} {platform.release()}",
        "cpus": os.cpu_count(),
        "python": platform.python_version(),
        "duckdb": _version("duckdb"),
        "chdb": _version("chdb"),
        "pyarrow": _version("pyarrow"),
        "pyiceberg": _version("pyiceberg"),
        "deltalake": _version("deltalake"),
        "engines": [ENGINE_LABELS[n] for n in engines],
    }
    if "spark" in engines:
        try:
            env["spark"] = engines["spark"].spark.version
        except Exception:
            pass
    try:
        with pg.connect(settings) as conn, conn.cursor() as cur:
            cur.execute("SHOW server_version")
            env["postgres"] = cur.fetchone()[0]
    except Exception:
        env["postgres"] = None
    try:
        env["git_commit"] = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True,
                                           text=True, cwd=settings.home, timeout=5).stdout.strip() or None
    except Exception:
        env["git_commit"] = None
    return env


def storage(settings: Settings, pg_sizes: dict[str, int] | None = None) -> list[dict]:
    """One row per table x format from the catalog, plus Iceberg/Delta metadata on top of Parquet.

    `pg_sizes` ({table: bytes}) gives the Postgres size to compare with; by default the size
    recorded with each conversion is used. Iceberg and Delta rows count only their metadata as
    their own: their data files are the Parquet copy's.
    """
    from .tableformats import REGISTRABLE, status

    rows = []
    for c in catalog.current(settings.warehouse):
        pg_bytes = (pg_sizes or {}).get(c.source_table, c.pg_total_bytes)
        opts = []
        if c.options.get("sort_by"):
            opts.append("sorted by " + ", ".join(c.options["sort_by"]))
        if c.options.get("partition_by"):
            opts.append(f"{c.options['transform']}({c.options['partition_by']})")
        rows.append({
            "table": c.source_table, "format": c.format, "label": FORMATS[c.format].label, "kind": "file format",
            "rows": c.rows, "data_files": c.data_files, "data_bytes": c.data_bytes,
            "avg_file_bytes": round(c.data_bytes / max(c.data_files, 1)),
            "metadata_files": c.metadata_files, "metadata_bytes": c.metadata_bytes,
            "write_seconds": round(c.write_seconds, 3),
            "smaller_than_postgres": round(pg_bytes / c.data_bytes, 2) if pg_bytes and c.data_bytes else None,
            "options": ", ".join(opts),
        })
        if c.format != "parquet":
            continue
        for tf in REGISTRABLE:
            st = status(settings, c.source_table, tf)
            if not st.ok:
                continue
            rows.append({
                "table": c.source_table, "format": tf, "label": target_label(tf), "kind": "table format",
                "rows": c.rows, "data_files": st.data_files, "data_bytes": c.data_bytes,
                "avg_file_bytes": round(c.data_bytes / max(st.data_files, 1)),
                "metadata_files": st.metadata_files, "metadata_bytes": st.metadata_bytes,
                "write_seconds": round(st.register_seconds, 3) if st.register_seconds is not None else None,
                "smaller_than_postgres": round(pg_bytes / c.data_bytes, 2) if pg_bytes and c.data_bytes else None,
                "options": "same files as Parquet; write time = register time",
            })
    return rows


def run(settings: Settings, engines: dict[str, Engine], queries: dict[str, str], keys: list[str] | None = None,
        runs: int = 5, warmup: bool = True, label: str = "", on_progress=None) -> Benchmark:
    """Run every query on Postgres and on every key, and collect storage and environment.

    `keys` defaults to every engine x target that has all the tables (see runner.all_keys);
    pairs an engine can't read are recorded as "not supported". `on_progress(done, total, text)`
    is called before each query and target.
    """
    start = time.perf_counter()
    keys = keys if keys is not None else all_keys(engines)
    unsupported = unsupported_keys(engines, sorted({split_key(k)[1] for k in keys}))
    rows: list[dict] = []
    per_query = len(keys) + 1
    total = per_query * len(queries)
    for qi, (name, sql) in enumerate(queries.items()):
        def progress(i, n, what, qi=qi, name=name):
            if on_progress and what != "done":
                on_progress(qi * per_query + i, total, f"{name} · {what}")

        results = run_all(settings, engines, sql, keys, runs=runs, warmup=warmup,
                          on_progress=progress, unsupported=unsupported)
        for r in summary_rows(results):
            rows.append({"query": name, **{k: r.get(k) for k in QUERY_FIELDS if k != "query"}})
    if on_progress:
        on_progress(total, total, "done")
    return Benchmark(
        label=label or time.strftime("%Y-%m-%d %H:%M"), runs=runs, warmup=warmup,
        environment=environment(settings, engines), storage=storage(settings), queries=rows,
        sql=dict(queries), seconds=round(time.perf_counter() - start, 1),
    )


# ---------------------------------------------------------------- history

def _connect(warehouse: Path) -> sqlite3.Connection:
    con = sqlite3.connect(warehouse / "pg2lake.db")
    con.executescript(BENCH_SCHEMA)
    return con


def save(warehouse: Path, b: Benchmark) -> Benchmark:
    """Store the benchmark in the pg2lake catalog and set its id."""
    warehouse.mkdir(parents=True, exist_ok=True)
    body = asdict(b)
    body.pop("id")
    with _connect(warehouse) as con:
        b.id = con.execute("INSERT INTO benchmarks (created_at, label, body) VALUES (?, ?, ?)",
                           (b.created_at, b.label, json.dumps(body, default=str))).lastrowid
    return b


def load(warehouse: Path, bench_id: int | None = None) -> Benchmark | None:
    """A saved benchmark by id, or the latest one; None if there is none."""
    if not (warehouse / "pg2lake.db").exists():
        return None
    with _connect(warehouse) as con:
        row = (con.execute("SELECT id, body FROM benchmarks WHERE id = ?", (bench_id,)) if bench_id is not None
               else con.execute("SELECT id, body FROM benchmarks ORDER BY id DESC LIMIT 1")).fetchone()
    if row is None:
        return None
    return Benchmark(**json.loads(row[1]), id=row[0])


def history(warehouse: Path) -> list[tuple[int, float, str]]:
    """(id, created_at, label) of every saved benchmark, newest first."""
    if not (warehouse / "pg2lake.db").exists():
        return []
    with _connect(warehouse) as con:
        return con.execute("SELECT id, created_at, label FROM benchmarks ORDER BY id DESC").fetchall()


# ---------------------------------------------------------------- export

def _csv(rows: list[dict], fields: list[str]) -> str:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=fields, extrasaction="ignore", lineterminator="\n")
    w.writeheader()
    for r in rows:
        w.writerow({k: (" ".join(f"{t:g}" for t in r[k]) if isinstance(r.get(k), list) else r.get(k))
                    for k in fields})
    return buf.getvalue()


def queries_csv(b: Benchmark) -> str:
    """One line per query x engine x target; runs_ms is the timed runs, space-separated."""
    return _csv(b.queries, QUERY_FIELDS)


def storage_csv(b: Benchmark) -> str:
    """One line per table x format (Iceberg/Delta: metadata on top of the Parquet files)."""
    return _csv(b.storage, STORAGE_FIELDS)


def _fmt_ms(v: float | None) -> str:
    if v is None:
        return "—"
    return f"{v:,.1f}" if v >= 1 else f"{v:.2f}"


def _human(n: float | None) -> str:
    from .cli import human

    return "—" if n is None else human(n)


def query_matrix(b: Benchmark, query: str) -> tuple[list[str], list[list[str]]]:
    """For one query: header and rows of a target x engine table of medians (ms).

    Cells say "not supported" for pairs an engine can't read, and carry a ✗ for mismatches.
    The fastest cell is in bold. Postgres is the last row.
    """
    qrows = [q for q in b.queries if q["query"] == query]
    engines = [e for e in ENGINE_LABELS.values() if any(q["engine"] == e for q in qrows)]
    fmts = [f for f in ["iceberg", "delta", *FORMATS] if any(q["format"] == f for q in qrows)]
    timed = [q for q in qrows if q["match"] in ("yes", "reference") and q["median_ms"] is not None]
    fastest = min(timed, key=lambda q: q["median_ms"])["key"] if timed else None

    def cell(q):
        if q is None:
            return ""
        if q["match"] == "not supported":
            return "not supported"
        if q["match"] == "error":
            return "error"
        text = _fmt_ms(q["median_ms"])
        if q["match"] == "no":
            text += " ✗"
        return f"**{text}**" if q["key"] == fastest else text

    header = ["format", *engines]
    rows = []
    for f in fmts:
        label = TARGET_LABEL.get(f) or FORMATS[f].label
        rows.append([label, *(cell(next((q for q in qrows if q["format"] == f and q["engine"] == e), None))
                              for e in engines)])
    pg = next((q for q in qrows if q["key"] == "postgres"), None)
    if pg:
        rows.append(["*Postgres*", cell(pg)] + [""] * (len(engines) - 1))
    return header, rows


TARGET_LABEL = {"iceberg": "Iceberg (Parquet)", "delta": "Delta Lake (Parquet)"}


def _md_table(header: list[str], rows: list[list[str]], align_right_from: int = 1) -> str:
    lines = ["| " + " | ".join(header) + " |",
             "|" + "|".join("---" if i < align_right_from else "---:" for i in range(len(header))) + "|"]
    lines += ["| " + " | ".join(r) + " |" for r in rows]
    return "\n".join(lines)


def markdown(b: Benchmark) -> str:
    """A readable report: environment, storage per table, then one median table per query."""
    env = b.environment
    out = [f"# pg2lake benchmark: {b.label}", ""]
    out.append(f"{b.runs} timed run{'s' if b.runs != 1 else ''} per query and target"
               f"{', after a separate first run' if b.warmup else ''}; medians in milliseconds. "
               f"Total time {b.seconds:,.0f} s.")
    out.append("")
    bits = [f"{env.get('system')} {env.get('machine')}, {env.get('cpus')} CPUs",
            f"Postgres {env.get('postgres')}", f"DuckDB {env.get('duckdb')}"]
    if env.get("chdb"):
        bits.append(f"chDB {env['chdb']}")
    if env.get("spark"):
        bits.append(f"Spark {env['spark']}")
    if env.get("git_commit"):
        bits.append(f"pg2lake {env['git_commit']}")
    out += ["**Environment:** " + " · ".join(bits), ""]

    if b.mismatches:
        out += ["**Mismatches:**", ""]
        out += [f"- {q['query']} · {q['target']}: {q['error']}" for q in b.mismatches]
        out.append("")
    else:
        n = sum(q["match"] == "yes" for q in b.queries)
        out += [f"Every result matched Postgres ({n} query × engine × target results).", ""]

    out += ["## Storage", ""]
    for table in sorted({s["table"] for s in b.storage}):
        srows = sorted((s for s in b.storage if s["table"] == table), key=lambda s: s["data_bytes"])
        out += [f"### {table} ({srows[0]['rows']:,} rows)", ""]
        out.append(_md_table(
            ["format", "data", "files", "avg file", "metadata", "meta files", "write / register s", "vs Postgres"],
            [[s["label"], _human(s["data_bytes"]), str(s["data_files"]), _human(s["avg_file_bytes"]),
              _human(s["metadata_bytes"]), str(s["metadata_files"]),
              "—" if s["write_seconds"] is None else f"{s['write_seconds']:,.2f}",
              "—" if s["smaller_than_postgres"] is None else f"{s['smaller_than_postgres']:.1f}× smaller"]
             for s in srows]))
        out.append("")

    out += ["## Queries", "", "Median ms. **Bold** = fastest. ✗ = different result from Postgres.", ""]
    for name, sql in b.sql.items():
        out += [f"### {name}", "", "```sql", sql.strip(), "```", ""]
        out += [_md_table(*query_matrix(b, name)), ""]

    reasons = {(q["engine"], q["format"]): q["error"] for q in b.queries if q["match"] == "not supported"}
    if reasons:
        out += ["## Not supported", ""]
        out += [f"- {e} · {f}: {why.removeprefix('not supported: ')}" for (e, f), why in sorted(reasons.items())]
        out.append("")
    return "\n".join(out)


def export(b: Benchmark, out_dir: Path) -> dict[str, Path]:
    """Write report.md, queries.csv, storage.csv and benchmark.json into `out_dir`."""
    out_dir.mkdir(parents=True, exist_ok=True)
    files = {
        "report.md": markdown(b),
        "queries.csv": queries_csv(b),
        "storage.csv": storage_csv(b),
        "benchmark.json": json.dumps(asdict(b), indent=2, default=str),
    }
    paths = {}
    for name, text in files.items():
        p = out_dir / name
        p.write_text(text)
        paths[name] = p
    return paths
