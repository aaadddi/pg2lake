"""`pg2lake bench`: the example queries on every engine and copy, saved and exported."""

import sys
from pathlib import Path

from .common import get_settings, open_engines_named, parse_targets


def _preset_names(text: str, PRESETS: dict) -> list[str]:
    """--queries value: "all", or comma-separated preset names (exact or unique partial match)."""
    if text == "all":
        return list(PRESETS)
    names = []
    for part in (p.strip() for p in text.split(",") if p.strip()):
        matches = [n for n in PRESETS if n.lower() == part.lower()] or \
                  [n for n in PRESETS if part.lower() in n.lower()]
        if len(matches) != 1:
            raise ValueError(f"--queries {part!r} matches {len(matches)} presets; see `pg2lake query --list-presets`")
        names.append(matches[0])
    return names


def cmd_bench(args) -> None:
    """`pg2lake bench`: preset queries on every engine x target, saved and exported.

    Writes report.md, queries.csv, storage.csv and benchmark.json to --out (default
    benchmarks/<timestamp>/) and keeps the run in the pg2lake catalog for the Compare tab.
    --history lists saved runs; --export ID re-exports one. Exits 1 on any mismatch.
    """
    import time as _time

    from ..query import benchmark
    from ..query.presets import for_tables
    from ..query.runner import NOT_RUN, all_keys, split_key

    s = get_settings()
    if args.history:
        for bid, created, label in benchmark.history(s.warehouse):
            b = benchmark.load(s.warehouse, bid)
            pairs = {q["key"] for q in b.queries if q["key"] != "postgres" and q["match"] not in NOT_RUN}
            print(f"{bid:>4}  {_time.strftime('%Y-%m-%d %H:%M', _time.localtime(created))}  {label[:30]:<32}"
                  f"{len(b.sql)} queries, {len(pairs)} engine × target pairs, {b.runs} runs, "
                  f"{len(b.mismatches)} mismatches")
        return
    if args.export is not None:
        b = benchmark.load(s.warehouse, args.export)
        if b is None:
            raise ValueError(f"No saved benchmark {args.export}; see `pg2lake bench --history`")
    else:
        if args.runs < 1:
            raise ValueError("--runs must be at least 1")
        engines = open_engines_named(args.engines)
        wanted = parse_targets(args.targets)
        keys = [k for k in all_keys(engines) if wanted is None or split_key(k)[1] in wanted]
        # Only tables that have copies: a query on anything else would fail on every target.
        examples = for_tables(s, sorted({t for e in engines.values() for ts in e.targets.values() for t in ts}))
        queries = {n: examples[n]["sql"] for n in _preset_names(args.queries, examples)}
        if not queries:
            raise ValueError("Nothing to benchmark: convert a table first")

        def progress(i, n, what):
            if not args.quiet and what != "done":
                print(f"[{i + 1}/{n}] {what}…", file=sys.stderr, flush=True)

        b = benchmark.run(s, engines, queries, keys, runs=args.runs, warmup=not args.no_warmup,
                          label=args.label or "", on_progress=progress)
        benchmark.save(s.warehouse, b)
    out = Path(args.out) if args.out else s.home / "benchmarks" / _time.strftime(
        "%Y%m%d-%H%M%S", _time.localtime(b.created_at))
    paths = benchmark.export(b, out)
    ran = {q["key"] for q in b.queries if q["key"] != "postgres" and q["match"] not in NOT_RUN}
    skipped = {q["key"] for q in b.queries if q["match"] in NOT_RUN} - ran
    print(f"✓ benchmark {b.id} ({b.label}): {len(b.sql)} queries × {len(ran)} engine × target pairs"
          f"{f' ({len(skipped)} not run)' if skipped else ''}, {b.runs} runs, {b.seconds:,.0f} s")
    for name, p in paths.items():
        print(f"   {p}")
    for q in b.mismatches:
        print(f"✗ {q['query']} · {q['target']}: {q['error']}")
    if b.mismatches:
        sys.exit(1)


def add_commands(sub) -> None:
    """Add `bench` to the parser."""
    p = sub.add_parser("bench", help="preset queries on every engine × target; saved, exported as md/csv/json")
    p.add_argument("--queries", default="all", help="preset names, comma-separated (partial names work), or all")
    p.add_argument("--targets", default="all", help="formats / table formats to include (default all)")
    p.add_argument("--engines", default="all", help="duckdb, clickhouse, spark, or all (default: all available)")
    p.add_argument("--runs", type=int, default=5, help="timed runs per query and target (default 5)")
    p.add_argument("--no-warmup", action="store_true", help="no separate first run")
    p.add_argument("--label", help="name for this run (default: date and time)")
    p.add_argument("--out", help="folder for report.md, queries.csv, storage.csv, benchmark.json "
                                 "(default benchmarks/<timestamp>)")
    p.add_argument("--history", action="store_true", help="list saved benchmark runs")
    p.add_argument("--export", type=int, metavar="ID", help="export a saved run instead of running")
    p.add_argument("-q", "--quiet", action="store_true", help="no progress on stderr")
    p.set_defaults(func=cmd_bench)
