"""`pg2lake query`: one query on Postgres and on every copy."""

import sys
from pathlib import Path

from ..connection.config import NoDatabase
from .common import get_settings, open_engines_named, parse_targets


def _examples() -> dict[str, dict]:
    """Example queries for the connected database; the TPC-H ones without one, or if it can't be reached."""
    import psycopg

    from .. import sources
    from ..query import presets

    try:
        s = get_settings()
        return presets.for_tables(s, sources.list_tables(s))
    except (NoDatabase, psycopg.Error, ConnectionError):
        return presets.PRESETS


def _query_sql(args) -> str:
    """The SQL to run: positional text, a --preset (exact or unique partial name), or a --file.

    `-` as the SQL or the file reads standard input.
    """
    given = [x for x in (args.sql, args.preset, args.file) if x]
    if len(given) != 1:
        raise ValueError("Give exactly one of: SQL text, --preset NAME, --file PATH (use - for stdin)")
    if args.preset:
        PRESETS = _examples()
        matches = [n for n in PRESETS if n.lower() == args.preset.lower()] or \
                  [n for n in PRESETS if args.preset.lower() in n.lower()]
        if len(matches) != 1:
            raise ValueError(f"--preset {args.preset!r} matches {len(matches)} presets; see --list-presets")
        return PRESETS[matches[0]]["sql"]
    if args.file:
        return sys.stdin.read() if args.file == "-" else Path(args.file).read_text()
    return sys.stdin.read() if args.sql == "-" else args.sql


def query_rows(results) -> list[dict]:
    """One summary row per target, fastest first: see runner.summary_rows."""
    from ..query.runner import summary_rows

    return summary_rows(results)


def cmd_query(args) -> None:
    """`pg2lake query`: one query on Postgres and on every engine x target; table, markdown,
    json or csv output. Exits 1 if any result differs from Postgres or fails.
    """
    import csv
    import json

    from ..query.runner import NO_COPY, NOT_RUN, all_keys, run_all, split_key, unsupported_keys

    if args.list_presets:
        for name, p in _examples().items():
            print(f"{name}\n    {p['why']}")
        return
    if args.runs < 1:
        raise ValueError("--runs must be at least 1")
    from ..query.compare import check_sql

    sql = check_sql(_query_sql(args))  # rejects anything but one SELECT / WITH up front
    s = get_settings()
    engines = open_engines_named(args.engines)
    wanted = parse_targets(args.targets)
    keys = [k for k in all_keys(engines) if wanted is None or split_key(k)[1] in wanted]
    present = {split_key(k)[1] for k in all_keys(engines)}
    if wanted is not None and wanted - present:
        raise ValueError(f"No converted copies for target(s) {', '.join(sorted(wanted - present))}; "
                         f"available: {', '.join(sorted(present))}")
    unsupported = unsupported_keys(engines, sorted(present if wanted is None else wanted))

    def progress(i, n, what):
        """Progress on stderr, so stdout stays clean for --format json/csv."""
        if what != "done":
            print(f"[{i + 1}/{n}] {what}…", file=sys.stderr, flush=True)

    results = run_all(s, engines, sql, keys, runs=args.runs, warmup=not args.no_warmup,
                      on_progress=None if args.quiet else progress, unsupported=unsupported)
    rows = query_rows(results)

    if args.format == "json":
        print(json.dumps({"sql": sql, "runs": args.runs, "warmup": not args.no_warmup, "results": rows}, indent=2))
    elif args.format == "csv":
        w = csv.DictWriter(sys.stdout, fieldnames=[k for k in rows[0] if k != "runs_ms"], extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    else:
        def f(v, suffix=""):
            """Format a cell: em dash for missing, 1 decimal, or 3 for small ratios (0.040x, not 0.0x)."""
            if v is None:
                return "—"
            if not isinstance(v, float):
                return str(v)
            return f"{v:,.3f}{suffix}" if suffix and v < 0.1 else f"{v:,.1f}{suffix}"
        cols = [("target", "target"), ("engine", "engine"), ("match", "match"), ("median ms", "median_ms"),
                ("min ms", "min_ms"), ("p95 ms", "p95_ms"), ("first ms", "first_ms"), ("rows", "rows"),
                ("vs Postgres", "vs_postgres")]
        cells = [[f(r[k], "×" if k == "vs_postgres" else "") for _, k in cols] for r in rows]
        if args.format == "markdown":
            print("| " + " | ".join(h for h, _ in cols) + " |")
            print("|" + "|".join("---" if i < 3 else "---:" for i in range(len(cols))) + "|")
            for c in cells:
                print("| " + " | ".join(c) + " |")
        else:
            widths = [max(len(h), *(len(c[i]) for c in cells)) for i, (h, _) in enumerate(cols)]
            print("  ".join(h.ljust(w) if i < 3 else h.rjust(w) for i, ((h, _), w) in enumerate(zip(cols, widths))))
            for c in cells:
                print("  ".join(v.ljust(w) if i < 3 else v.rjust(w) for i, (v, w) in enumerate(zip(c, widths))))
        print(f"\n{args.runs} timed run{'s' if args.runs != 1 else ''} per target"
              f"{', after a separate first run' if not args.no_warmup else ''}; "
              f"vs Postgres = Postgres median ÷ target median.")
        for r in rows:
            if r["error"]:
                mark = "·" if r["match"] in NOT_RUN else "✗"
                print(f"{mark} {r['target']}: {r['error']}")
        if args.show_rows:
            res = results[0].result
            if not res.error:
                print(f"\nPostgres result ({len(res.rows):,} rows{', truncated' if res.truncated else ''}):")
                print("  " + " | ".join(res.columns))
                for row in res.rows[: args.show_rows]:
                    print("  " + " | ".join(str(v) for v in row))

    # A target asked for by name that couldn't be compared is a failure too, and so is comparing nothing at all.
    not_run = [r for r in rows if r["match"] == NO_COPY]
    if any(r["match"] in ("no", "error") for r in rows) or not any(r["match"] == "yes" for r in rows) or (
            wanted is not None and not_run):
        sys.exit(1)


def add_commands(sub) -> None:
    """Add `query` to the parser."""
    p = sub.add_parser("query", help="run one query on Postgres and every converted copy; timings + result match")
    p.add_argument("sql", nargs="?", help="SQL text, or - to read stdin")
    p.add_argument("--preset", metavar="NAME", help="an example query by name (or part of it); see --list-presets")
    p.add_argument("--file", metavar="PATH", help="read the SQL from a file (- for stdin)")
    p.add_argument("--targets", default="all",
                   help="comma-separated: iceberg,delta,parquet,orc,avro,vortex,lance,arrow (default all)")
    p.add_argument("--engines", default="all", help="duckdb, clickhouse, spark, or all (default: all available)")
    p.add_argument("--runs", type=int, default=3, help="timed runs per target (default 3)")
    p.add_argument("--no-warmup", action="store_true", help="don't do a separate first run")
    p.add_argument("--format", default="table", choices=["table", "markdown", "json", "csv"])
    p.add_argument("--show-rows", type=int, default=0, metavar="N", help="also print the first N rows of the Postgres result")
    p.add_argument("--list-presets", action="store_true")
    p.add_argument("-q", "--quiet", action="store_true", help="no progress on stderr")
    p.set_defaults(func=cmd_query)
