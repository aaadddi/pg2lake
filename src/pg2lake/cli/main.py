"""pg2lake command-line interface: one `cmd_*` function per subcommand, parsers in main().

Imports of the heavier modules happen inside each command, so `pg2lake --help` stays fast.
Exit codes: 0 ok, 1 a check failed (verify / query mismatch), 2 bad input, 3 verify ran out of time: try again,
4 verify found copies that are intact, but older than the source.
"""

import argparse
import subprocess
import sys
from pathlib import Path

from ..connection.config import NoDatabase, Settings, make_settings, to_environment
from ..formatting import human

# --url / --password / --schema / --home of the running command (set by main).
_CONNECTION: dict = {}


def get_settings() -> Settings:
    """Settings for this command: its connection options, then the environment, then pg2lake.toml."""
    return make_settings(**_CONNECTION)


def _layout_args(p: argparse.ArgumentParser) -> None:
    """Add the shared partitioning options (--partition-by, --transform) to a subcommand."""
    p.add_argument("--partition-by", metavar="COLUMN", help="date/time column to partition on")
    p.add_argument(
        "--transform", default="month", choices=["year", "month", "day", "identity"],
        help="how to bucket the partition column (default: month)",
    )


def _folder_arg(p: argparse.ArgumentParser) -> None:
    """Add --folder, where to keep the copies, to a subcommand."""
    p.add_argument("--folder", default="", help="full path of the folder to keep the copies in, or "
                                                "s3://bucket/folder (default: where they are now, or the project's out/)")


def cmd_export(args) -> None:
    """`pg2lake convert`: each table x each format, then print rows, sizes and the ratio to Postgres."""
    from .. import sources
    from ..copies.destination import formats_for
    from ..copies.export import export_table
    from ..copies.formats import get_format, parse_formats

    s = get_settings()
    fmts = parse_formats(getattr(args, "formats", None) or "parquet")
    fmts, left_out = formats_for(args.folder, fmts) if args.formats == "all" else (fmts, [])
    if left_out:
        print(f"Leaving out {', '.join(left_out)}: can't be kept in S3")
    for table in args.tables:
        for fmt in fmts:
            # Partitioning is Parquet-only for now; other formats get the same rows, sorted, unpartitioned.
            part = args.partition_by if get_format(fmt).supports_partitioning else None
            r = export_table(
                s, table, fmt=fmt,
                target_file_size=args.target_file_size,
                partition_by=part,
                transform=args.transform,
                sort_by=args.sort_by.split(",") if args.sort_by else None,
                folder=args.folder,
            )
            avg = r.bytes / r.files if r.files else 0
            ratio = r.pg_total_bytes / r.bytes if r.bytes else 0
            note = " (partitioning skipped: parquet only)" if args.partition_by and not part else ""
            print(f"✓ {table} → {fmt} in {r.seconds:.1f}s → {r.dest}{note}")
            print(f"   rows          {r.rows:,}")
            for col, note in r.conversions.items():
                print(f"   converted     {col}: {note}")
            print(f"   {sources.LABELS[s.kind]} size {human(r.pg_total_bytes)} (table {human(r.pg_table_bytes)})")
            print(f"   data          {human(r.bytes)} in {r.files} files (avg {human(avg)})  → {ratio:.1f}× smaller")
            if r.metadata_files:
                print(f"   metadata      {human(r.metadata_bytes)} in {r.metadata_files} files")


def _table_formats(text: str) -> list[str]:
    """--as value ("iceberg,delta" or "all") -> a list of registrable table formats."""
    from ..copies.tableformats import parse_registrable

    return parse_registrable(text)


def cmd_register(args) -> None:
    """`pg2lake register`: the latest Parquet copy -> Iceberg and/or Delta (metadata only)."""
    from ..copies.tableformats import TABLE_FORMATS, register

    s = get_settings()
    for table in args.tables:
        for tf in _table_formats(args.as_):
            r = register(s, table, tf)
            print(f"✓ registered {table} as {TABLE_FORMATS[tf]} in {r.register_seconds:.2f}s (metadata only, no data copied)")
            print(f"   {r.data_files} data files; metadata {human(r.metadata_bytes)} in {r.metadata_files} files")
            print(f"   {r.location}")


def cmd_sync(args) -> None:
    """`pg2lake sync`: convert to Parquet, register, then verify on DuckDB (unless --no-verify)."""
    from ..copies.catalog import is_s3
    from ..copies.destination import choose_folder

    if s3_tables := [t for t in args.tables if is_s3(choose_folder(get_settings(), t, "parquet", args.folder))]:
        raise ValueError(f"sync makes Iceberg and Delta tables, which can't be in S3 yet ({', '.join(s3_tables)}). "
                         "Use convert and verify, or --folder with a folder on this computer.")
    args.formats = "parquet"
    cmd_export(args)
    cmd_register(args)
    if not args.no_verify:
        cmd_verify(argparse.Namespace(tables=args.tables, formats=",".join(["parquet", *_table_formats(args.as_)]),
                                      engines="duckdb", timeout="60s", just_made=True))


def _parse_targets(text: str | None) -> set[str] | None:
    """--formats / --targets: file formats and table formats (iceberg, delta); None = all."""
    from ..copies.formats import parse_formats

    if not text or text == "all":
        return None
    names = [n.strip() for n in text.split(",") if n.strip()]
    table_fmts = {"iceberg", "delta"} & set(names)
    file_fmts = [n for n in names if n not in table_fmts]
    return table_fmts | (set(parse_formats(",".join(file_fmts))) if file_fmts else set())


def _engines(text: str | None):
    """--engines value -> opened engines. Fails clearly for unknown names or engines not running."""
    from ..query.engines import open_engines, pick

    return open_engines(get_settings(), pick(text))


def cmd_verify(args) -> None:
    """`pg2lake verify`: every engine x copy against the source, row by row and by totals (verify_all).

    Prints one line per pair; exits 1 if any copy differs, fails, or was left out as broken, and 3 if the only problem is
    that a replicated table couldn't be brought up to date within --timeout, or 4 if it is that the source changed after
    copies were made. sync has just made them, so there that is no failure.
    """
    from ..doctor.health import parse_duration
    from ..query.runner import all_keys, split_key, target_label, verify_all
    from ..verify.rowcheck import OUTDATED, WAITING

    s = get_settings()
    engines = _engines(args.engines)
    wanted = _parse_targets(args.formats)
    failed = waiting = outdated = False
    for eng in engines.values():
        for name, why in eng.problems.items():
            print(f"✗ {name} [{eng.label}]: {why}")
            failed = True
    tables = args.tables or sorted({t for e in engines.values() for ts in e.targets.values() for t in ts})
    for table in tables:
        keys = [k for k in all_keys(engines, table) if wanted is None or split_key(k)[1] in wanted]
        for r in verify_all(s, engines, table, keys, parse_duration(args.timeout)):
            print(f"{r.symbol} {table} [{target_label(r.key)}]: {r.detail}")
            waiting |= r.status == WAITING
            outdated |= r.status == OUTDATED
            failed |= not r.ok and r.status not in (WAITING, OUTDATED)
    if failed or waiting:
        sys.exit(1 if failed else 3)
    if outdated and not args.just_made:
        sys.exit(4)


def cmd_checks(args) -> None:
    """`pg2lake checks`: the saved results of verify, newest first, with what was wrong."""
    from ..formatting import local_time
    from ..query.runner import target_label
    from ..verify import checks
    from ..verify.rowcheck import MATCHED

    found = checks.history(get_settings().warehouse, args.table, args.limit)
    if not found:
        print("No checks are saved yet. Run `pg2lake verify`.")
    for c in found:
        at = f" at log position {c.position}" if c.position else ""
        print(f"{checks.SYMBOLS[c.status]} {local_time(c.checked_at)}  {c.table}: {c.status}, "
              f"{c.matched} of {len(c.results)} copies identical{at}, {c.seconds:.1f} s")
        for r in c.results:
            if r["status"] != MATCHED:
                print(f"    {target_label(r['key'])}: {r['message']}")


def cmd_catalog(args) -> None:
    """`pg2lake catalog`: converted datasets with files, bytes, metadata and write time, then the
    Iceberg / Delta / Lance state of each table. --history lists superseded conversions too.
    """
    from ..copies import catalog
    from ..copies.formats import FORMATS

    s = get_settings()
    rows = catalog.history(s.warehouse, args.table) if args.history else catalog.current(s.warehouse, args.table)
    if not rows:
        print("Catalog is empty. Run `pg2lake convert TABLE --formats all` first.")
        return
    print(f"{'table':<12}{'format':<9}{'rows':>12}{'files':>7}{'data':>11}{'avg file':>11}"
          f"{'meta files':>11}{'meta':>10}{'write s':>9}{'vs pg':>8}  read by DuckDB via")
    for c in rows:
        avg = c.data_bytes / c.data_files if c.data_files else 0
        ratio = f"{c.pg_total_bytes / c.data_bytes:.1f}×" if c.pg_total_bytes and c.data_bytes else ""
        print(f"{c.source_table:<12}{c.format:<9}{c.rows:>12,}{c.data_files:>7}{human(c.data_bytes):>11}"
              f"{human(avg):>11}{c.metadata_files:>11}{human(c.metadata_bytes):>10}{c.write_seconds:>9.1f}"
              f"{ratio:>8}  {FORMATS[c.format].read_via}")
    if args.history:
        return
    from ..copies.tableformats import TABLE_FORMATS, status

    print(f"\n{'table':<12}{'table format':<14}{'state':<16}{'data files':>11}{'meta files':>11}{'meta':>10}"
          f"{'register s':>11}  detail")
    for table in sorted({c.source_table for c in rows}):
        for tf in TABLE_FORMATS:
            st = status(s, table, tf)
            reg = f"{st.register_seconds:.2f}" if st.register_seconds is not None else ""
            print(f"{table:<12}{TABLE_FORMATS[tf]:<14}{st.state:<16}{st.data_files or '':>11}"
                  f"{st.metadata_files or '':>11}{human(st.metadata_bytes) if st.metadata_bytes else '':>10}"
                  f"{reg:>11}  {st.detail}")


def cmd_storage(args) -> None:
    """`pg2lake storage`: bytes and number of files per format, next to Postgres."""
    import csv
    import json

    from ..copies import disk_use

    s = get_settings()
    rows, missing = disk_use.report(s, args.table), {}
    if not rows:
        print("Nothing converted yet. Run `pg2lake convert TABLE --formats all` first.")
        return
    if args.format == "json":
        print(json.dumps(rows, indent=2))
        return
    if args.format == "csv":
        w = csv.DictWriter(sys.stdout, fieldnames=disk_use.REPORT_FIELDS)
        w.writeheader()
        w.writerows(rows)
        return
    tables = list(dict.fromkeys(r["table"] for r in rows))
    if len(tables) > 1:
        tot, missing = disk_use.totals(s)
        rows += tot
        tables.append(tot[0]["table"]) if tot else None

    head = ["format", "total size", "vs Postgres", "data files", "metadata files", "avg data file", "metadata", "write s"]
    for t in tables:
        cells = []
        for r in (r for r in rows if r["table"] == t):
            cells.append([
                r["label"] + (" *" if r["shares_parquet_files"] else ""), human(r["total_bytes"]),
                "" if r["format"] == "postgres" or not r["smaller_than_postgres"]
                else f"{r['smaller_than_postgres']:.1f}× smaller",
                *("—" if r[k] is None else f"{r[k]:,}" for k in ("data_files", "metadata_files")),
                *("—" if r[k] is None else human(r[k]) for k in ("avg_file_bytes", "metadata_bytes")),
                "—" if r["write_seconds"] is None else f"{r['write_seconds']:,.2f}"])
        n = next(r["rows"] for r in rows if r["table"] == t)
        if args.format == "markdown":
            print(f"### {t} ({n:,} rows)\n\n| " + " | ".join(head) + " |")
            print("|---|" + "---:|" * (len(head) - 1))
            for c in cells:
                print("| " + " | ".join(c) + " |")
        else:
            print(f"{t} ({n:,} rows)")
            widths = [max(len(h), *(len(c[i]) for c in cells)) for i, h in enumerate(head)]
            for c in [head, *cells]:
                print("  " + "  ".join(v.ljust(w) if i == 0 else v.rjust(w) for i, (v, w) in enumerate(zip(c, widths))))
        print()
    if any(r["shares_parquet_files"] for r in rows):
        print("* Uses the Parquet copy's data files: keeping it next to Parquet adds only its metadata.")
    for label, lacks in missing.items():
        print(f"Not in the total: {label} (no copy of {', '.join(lacks)})")


def cmd_tables(args) -> None:
    """`pg2lake tables`: source size vs the Iceberg copy, file count and partitioning."""
    from .. import sources
    from ..copies import lakehouse

    s = get_settings()
    lake = set(lakehouse.list_tables(s))
    print(f"{'table':<16}{'source':>12}{'lakehouse':>12}{'files':>7}{'ratio':>8}  partitioning")
    for table in sources.list_tables(s):
        p = sources.table_stats(s, table)
        if table in lake:
            l = lakehouse.table_stats(s, table)
            ratio = p["total_bytes"] / l["bytes"] if l["bytes"] else 0
            print(f"{table:<16}{human(p['total_bytes']):>12}{human(l['bytes']):>12}{l['files']:>7}{ratio:>7.1f}×  {l['partitioning']}")
        else:
            print(f"{table:<16}{human(p['total_bytes']):>12}{'—':>12}{'':>7}{'':>8}  (not in lakehouse)")


def cmd_doctor(args) -> None:
    """`pg2lake doctor`: health score and recommendations for each Iceberg table (text or --json)."""
    import json

    from ..copies import lakehouse
    from ..doctor import health

    s = get_settings()
    catalog = lakehouse.get_catalog(s)
    tables = args.tables or lakehouse.list_tables(s)
    reports = []
    for table in tables:
        facts = health.gather(catalog.load_table((s.namespace, table)), name=table)
        reports.append(health.diagnose(
            facts,
            sort_key=args.sort_key,
            small_file_size=health.parse_size(args.small_file_size),
            retention_s=health.parse_duration(args.retention),
        ))
    if args.json:
        if args.apply:
            raise ValueError("--apply prints a human report; run it without --json")
        print(json.dumps([r.to_dict() for r in reports], indent=2, default=str))
        return

    marks = {"ok": "✓", "warn": "!", "bad": "✗"}
    for r in reports:
        o = r.overview
        print(f"{r.table}: {r.score}/100   {o['rows']:,} rows, {o['data_files']} files, {human(o['bytes'])}, "
              f"partitioning {o['partitioning']}, sort order {o['sort_order']}")
        for c in r.checks:
            pts = f"-{c.penalty:4.1f}/{c.weight:<2}" if c.weight else "   n/a  "
            print(f"  {marks[c.status]} {c.title:<14}{pts}  {c.summary}")
        if r.recommendations:
            print("  recommendations:")
            for i, rec in enumerate(r.recommendations, 1):
                print(f"    {i}. {rec}")
        if args.apply or args.dry_run:
            _doctor_apply(s, r, args)
        print()


def _doctor_apply(s, report, args) -> None:
    """--dry-run: print the plan. --apply: run it, then print before → after and the proof."""
    from ..copies import lakehouse
    from ..doctor import health, maintenance

    tbl = lakehouse.get_catalog(s).load_table((s.namespace, report.table))
    facts = health.gather(tbl, name=report.table)
    retention = health.parse_duration(args.retention)
    small = health.parse_size(args.small_file_size)
    actions = maintenance.plan(facts, report, retention_s=retention, small_file_size=small,
                               target_file_size=health.parse_size(args.target_file_size)
                               if args.target_file_size else None)
    if not actions:
        print("  nothing to do")
        return
    print("  plan:" if args.dry_run else "  applying:")
    for a in actions:
        print(f"    - {a.title}  (because: {a.reason})")
    if args.dry_run:
        return
    res = maintenance.apply(s, report.table, actions, small_file_size=small, retention_s=retention,
                            sort_key=args.sort_key)
    b, a = res.before, res.after

    def row(label, x, y):
        print(f"    {label:<14}{x!s:>22}  →  {y}")

    print(f"  result ({res.seconds:.1f}s):")
    row("score", f"{b['score']}/100", f"{a['score']}/100")
    row("data files", b["files"], a["files"])
    row("data size", human(b["bytes"]), human(a["bytes"]))
    row("delete files", b["delete_files"], a["delete_files"])
    row("snapshots", b["snapshots"], a["snapshots"])
    row("manifests", b["manifests"], a["manifests"])
    row("partitioning", b["partitioning"], a["partitioning"])
    row("sort order", b["sort_order"], a["sort_order"])
    if b["scan_seconds"] is not None and a["scan_seconds"] is not None:
        row("full scan", f"{b['scan_seconds'] * 1000:,.1f} ms", f"{a['scan_seconds'] * 1000:,.1f} ms")
    for d in res.actions:
        print(f"    {'✓' if not res.rolled_back else '✗'} {d['kind']}: {d['result']}")
    if res.rolled_back:
        print(f"  ✗ rolled back: the rewritten table did not match ({res.verify_message})")
        sys.exit(1)
    print("  The Parquet copy in out/ is unchanged; Iceberg now has its own files. "
          "Restart `pg2lake ui` or press Reload datasets.")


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
    engines = _engines(args.engines)
    wanted = _parse_targets(args.targets)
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
        engines = _engines(args.engines)
        wanted = _parse_targets(args.targets)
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


def cmd_cdc(args) -> None:
    """`pg2lake cdc ...`: keep Iceberg copies up to date from Postgres's log (see cdc.py)."""
    from . import cdc as cli_cdc

    cli_cdc.run(get_settings(), args)


def cmd_config(args) -> None:
    """`pg2lake config`: show the settings in use, or create the settings file (see config.py)."""
    from . import config as cli_config

    if args.init:
        cli_config.create()
    else:
        cli_config.show(get_settings)


def cmd_ui(args) -> None:
    """`pg2lake ui`: start the Streamlit interface; extra arguments go to `streamlit run`."""
    import importlib.util
    import os

    if importlib.util.find_spec("streamlit") is None:
        raise ValueError('The interface needs the ui extra: pip install "pg2lake[ui]"')
    app = Path(__file__).parents[1] / "ui" / "app.py"
    # The connection goes through the environment, not the arguments: those show up in `ps`.
    try:
        env = {**os.environ, **to_environment(get_settings())}
    except NoDatabase:          # the interface can connect to one itself
        env = dict(os.environ)
    sys.exit(subprocess.call([sys.executable, "-m", "streamlit", "run", str(app), *args.extra], env=env))


def main(argv: list[str] | None = None) -> None:
    """Entry point (the `pg2lake` script). Bad input (ValueError, missing file) exits 2 with a
    one-line error instead of a traceback.
    """
    parser = argparse.ArgumentParser(prog="pg2lake", description="Move Postgres tables into a healthy Iceberg lakehouse.")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("convert", aliases=["export"], help="Postgres table(s) → files in out/<format>/<table>/")
    p.add_argument("tables", nargs="+")
    p.add_argument("--formats", default="parquet",
                   help="comma-separated: parquet,orc,avro,vortex,lance,arrow, or 'all' (default parquet)")
    p.add_argument("--target-file-size", default="256MB", help="roll over to a new file at this size (default 256MB)")
    p.add_argument("--sort-by", metavar="COL1,COL2", help="sort rows before writing (tighter min/max stats)")
    _layout_args(p)
    _folder_arg(p)
    p.set_defaults(func=cmd_export)

    p = sub.add_parser("register", help="Parquet copy → Iceberg and/or Delta table (no data copied)")
    p.add_argument("tables", nargs="+")
    p.add_argument("--as", dest="as_", default="iceberg", help="iceberg, delta, or all (default iceberg)")
    p.set_defaults(func=cmd_register)

    p = sub.add_parser("sync", help="convert to Parquet + register + verify")
    p.add_argument("tables", nargs="+")
    p.add_argument("--as", dest="as_", default="iceberg", help="iceberg, delta, or all (default iceberg)")
    p.add_argument("--target-file-size", default="256MB")
    p.add_argument("--sort-by", metavar="COL1,COL2")
    p.add_argument("--no-verify", action="store_true")
    _layout_args(p)
    _folder_arg(p)
    p.set_defaults(func=cmd_sync)

    p = sub.add_parser("verify", help="check every converted copy matches the source, row by row")
    p.add_argument("tables", nargs="*", help="default: all converted tables")
    p.add_argument("--formats", help="only these targets, e.g. orc,iceberg,delta (default: all)")
    p.add_argument("--engines", default="all", help="duckdb, clickhouse, spark, or all (default: all available)")
    p.add_argument("--timeout", default="60s", help="how long to wait for a replicated table to be up to date, e.g. 5m "
                                                    "(default 60s)")
    p.set_defaults(func=cmd_verify, just_made=False)

    p = sub.add_parser("checks", help="earlier results of verify, newest first")
    p.add_argument("table", nargs="?")
    p.add_argument("--limit", type=int, default=20, help="how many to show (default 20)")
    p.set_defaults(func=cmd_checks)

    p = sub.add_parser("catalog", help="converted datasets with files, bytes, metadata and write time")
    p.add_argument("table", nargs="?")
    p.add_argument("--history", action="store_true", help="every conversion, not just the latest per format")
    p.set_defaults(func=cmd_catalog)

    p = sub.add_parser("storage", help="disk use and number of files per format, next to Postgres")
    p.add_argument("table", nargs="?", help="default: every converted table, plus the total")
    p.add_argument("--format", default="table", choices=["table", "markdown", "json", "csv"])
    p.set_defaults(func=cmd_storage)

    p = sub.add_parser("tables", help="sizes in Postgres vs the lakehouse")
    p.set_defaults(func=cmd_tables)

    p = sub.add_parser("doctor", help="health score (0-100) and recommended fixes for lakehouse tables")
    p.add_argument("tables", nargs="*", help="default: all lakehouse tables")
    p.add_argument("--sort-key", metavar="COLUMN", help="column to judge clustering on (default: sort order, else partition column)")
    p.add_argument("--small-file-size", default="16MB", help="files under this are small (default 16MB)")
    p.add_argument("--retention", default="5d", help="snapshots older than this can be expired (default 5d)")
    p.add_argument("--json", action="store_true", help="machine-readable output")
    p.add_argument("--dry-run", action="store_true", help="show what --apply would do, change nothing")
    p.add_argument("--apply", action="store_true",
                   help="fix it: rewrite (compact, repartition, sort), expire snapshots, remove orphans; "
                        "data verified identical, else rolled back")
    p.add_argument("--target-file-size", help="file size for the rewrite (default: the table's, 256MB)")
    p.set_defaults(func=cmd_doctor)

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

    p = sub.add_parser("cdc", help="keep Iceberg copies up to date from Postgres's log (see docs/cdc.md)")
    p.add_argument("action", choices=["check", "init", "run", "status", "snapshot", "history", "changes", "set", "drop"],
                   help="check: is Postgres ready; init: create the slot and take the first snapshot; run: apply "
                        "changes on a schedule; status: position and WAL held; snapshot: take a manual one; "
                        "history: list snapshots; changes: list a table's changes; set: change the schedule; "
                        "drop: remove the slot, keep the copies")
    p.add_argument("tables", nargs="*", help="for check (default: all), init and changes")
    p.add_argument("--format", default="iceberg", help="init: only iceberg for now")
    p.add_argument("--destination", default="", help="init: local or s3 (default: what --folder says)")
    p.add_argument("--folder", default="", help="init: where to write the tables: a full path, or s3://bucket/folder "
                                               "(default: the project's warehouse/)")
    p.add_argument("--every", help="init, set: how often `cdc run` takes a snapshot (default 60s, or 5m to S3)")
    p.add_argument("--retention", help="init, set: how long past data can be opened (default 1h)")
    p.add_argument("--history", help="init, set: how long snapshots and changes stay listed (default 30d)")
    p.add_argument("--name", default="", help="snapshot: a name for it")
    p.add_argument("--snapshot", type=int, metavar="ID", help="changes: only those of this snapshot")
    p.add_argument("--key", help="changes: only the row with this primary key value")
    p.add_argument("--limit", type=int, default=50, help="history, changes: how many to list (default 50)")
    p.add_argument("--target-file-size", help="init: smaller files make updates cheaper (default 64MB, or 32MB in S3)")
    p.add_argument("--replace", action="store_true", help="init: replace existing Iceberg tables of the same name")
    p.add_argument("--once", action="store_true", help="run: catch up once and exit")
    p.set_defaults(func=cmd_cdc)

    p = sub.add_parser("config", help="show the settings in use, or create the settings file (pg2lake.toml)")
    p.add_argument("--init", action="store_true", help="create pg2lake.toml from the template, for you to fill in")
    p.set_defaults(func=cmd_config)

    p = sub.add_parser("ui",help="open the comparison interface in your browser (extra options go to streamlit)")
    p.set_defaults(func=cmd_ui)

    for p in {id(p): p for p in sub.choices.values()}.values():
        g = p.add_argument_group("connection")
        g.add_argument("--kind", choices=["postgres", "mysql"],
                       help="which kind of database --url points at (default: $PG2LAKE_KIND, then pg2lake.toml, else postgres)")
        g.add_argument("--url", metavar="URL", help="postgresql://user@host:5432/dbname, or mysql://user@host:3306/db, "
                                                   "or \"host=... dbname=...\" (default: $PG2LAKE_PG_DSN, then "
                                                   "pg2lake.toml)")
        g.add_argument("-W", "--password", action="store_true", dest="ask_password",
                       help="ask for the password (keeps it out of your shell history; $PG2LAKE_PASSWORD and pg2lake.toml work too)")
        g.add_argument("--schema", help="schema (Postgres) or database (MySQL) to read (default: public; for MySQL, "
                                       "the database in the URL)")
        g.add_argument("--home", metavar="DIR", help="folder for copies and catalogs (default: one per database "
                                                     "under pg2lake-data/)")

    args, extra = parser.parse_known_args(argv)
    if extra and args.command != "ui":
        parser.error(f"unrecognized arguments: {' '.join(extra)}")
    args.extra = extra
    import psycopg

    from .. import sources
    from ..connection.config import describe

    _CONNECTION.clear()
    try:
        if args.ask_password:
            import getpass

            _CONNECTION["password"] = getpass.getpass("Database password: ")
        _CONNECTION.update(url=args.url, schema=args.schema, home=args.home, kind=args.kind)
        args.func(args)
    except (ValueError, FileNotFoundError, ConnectionError, ImportError) as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(2)
    except psycopg.OperationalError as e:
        s = get_settings()
        label = sources.LABELS.get(s.kind, s.kind)
        print(f"error: can't reach {label} at {describe(s)}: {str(e).strip().splitlines()[0]}\n"
              "Pass --url postgresql://user@host:5432/dbname (and -W to type the password).", file=sys.stderr)
        sys.exit(2)
    finally:
        _CONNECTION.clear()
