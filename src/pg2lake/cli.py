"""pg2lake command-line interface."""

import argparse
import subprocess
import sys
from pathlib import Path

from .config import get_settings


def human(n: float) -> str:
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if abs(n) < 1024 or unit == "TB":
            return f"{n:,.1f} {unit}" if unit != "B" else f"{int(n)} B"
        n /= 1024
    return str(n)


def _layout_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--partition-by", metavar="COLUMN", help="date/time column to partition on")
    p.add_argument(
        "--transform", default="month", choices=["year", "month", "day", "identity"],
        help="how to bucket the partition column (default: month)",
    )


def cmd_export(args) -> None:
    from .export import export_table
    from .formats import get_format, parse_formats

    s = get_settings()
    fmts = parse_formats(getattr(args, "formats", None) or "parquet")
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
            )
            avg = r.bytes / r.files if r.files else 0
            ratio = r.pg_total_bytes / r.bytes if r.bytes else 0
            note = " (partitioning skipped: parquet only)" if args.partition_by and not part else ""
            print(f"✓ {table} → {fmt} in {r.seconds:.1f}s → {r.dest}{note}")
            print(f"   rows          {r.rows:,}")
            print(f"   Postgres size {human(r.pg_total_bytes)} (table {human(r.pg_table_bytes)})")
            print(f"   data          {human(r.bytes)} in {r.files} files (avg {human(avg)})  → {ratio:.1f}× smaller")
            if r.metadata_files:
                print(f"   metadata      {human(r.metadata_bytes)} in {r.metadata_files} files")


def cmd_register(args) -> None:
    from .lakehouse import register_table

    s = get_settings()
    for table in args.tables:
        r = register_table(s, table, partition_by=args.partition_by, transform=args.transform)
        print(f"✓ registered {s.namespace}.{table} in {r.seconds:.1f}s (metadata only, no data copied)")
        print(f"   {r.rows:,} rows in {r.files} files, {human(r.bytes)}; partitioning: {r.partitioned_by or 'none'}")
        print(f"   metadata: {r.metadata_location}")


def cmd_sync(args) -> None:
    cmd_export(args)
    cmd_register(args)
    if not args.no_verify:
        cmd_verify(argparse.Namespace(tables=args.tables, formats="parquet,iceberg"))


def cmd_verify(args) -> None:
    from . import lakehouse
    from .compare import run_postgres, verify_sql, verify_table
    from .formats import parse_formats

    s = get_settings()
    con, targets = lakehouse.connect_all(s)
    wanted = None
    if args.formats:
        names = [n.strip() for n in args.formats.split(",") if n.strip()]
        wanted = {"iceberg"} & set(names) | set(parse_formats(",".join(n for n in names if n != "iceberg") or "all"))
        if names == ["iceberg"]:
            wanted = {"iceberg"}
    tables = args.tables or sorted({t for ts in targets.values() for t in ts})
    failed = False
    for table in tables:
        pg_result = run_postgres(s, verify_sql(s, table), runs=1)  # once per table, reused for every target
        for target, names in targets.items():
            if table not in names or (wanted is not None and target not in wanted):
                continue
            ok, msg = verify_table(s, table, con, target=target, pg_result=pg_result)
            print(f"{'✓' if ok else '✗'} {table} [{target}]: {msg}")
            failed |= not ok
    if failed:
        sys.exit(1)


def cmd_catalog(args) -> None:
    from . import catalog
    from .formats import FORMATS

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


def cmd_tables(args) -> None:
    from . import lakehouse, pg

    s = get_settings()
    lake = set(lakehouse.list_tables(s))
    print(f"{'table':<16}{'postgres':>12}{'lakehouse':>12}{'files':>7}{'ratio':>8}  partitioning")
    for table in pg.list_tables(s):
        p = pg.table_stats(s, table)
        if table in lake:
            l = lakehouse.table_stats(s, table)
            ratio = p["total_bytes"] / l["bytes"] if l["bytes"] else 0
            print(f"{table:<16}{human(p['total_bytes']):>12}{human(l['bytes']):>12}{l['files']:>7}{ratio:>7.1f}×  {l['partitioning']}")
        else:
            print(f"{table:<16}{human(p['total_bytes']):>12}{'—':>12}{'':>7}{'':>8}  (not in lakehouse)")


def cmd_doctor(args) -> None:
    import json

    from . import doctor, lakehouse

    s = get_settings()
    catalog = lakehouse.get_catalog(s)
    tables = args.tables or lakehouse.list_tables(s)
    reports = []
    for table in tables:
        facts = doctor.gather(catalog.load_table((s.namespace, table)), name=table)
        reports.append(doctor.diagnose(
            facts,
            sort_key=args.sort_key,
            small_file_size=doctor.parse_size(args.small_file_size),
            retention_s=doctor.parse_duration(args.retention),
        ))
    if args.json:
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
        print()


def cmd_ui(args) -> None:
    app = Path(__file__).with_name("app.py")
    sys.exit(subprocess.call([sys.executable, "-m", "streamlit", "run", str(app), *args.extra]))


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="pg2lake", description="Move Postgres tables into a healthy Iceberg lakehouse.")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("convert", aliases=["export"], help="Postgres table(s) → files in out/<format>/<table>/")
    p.add_argument("tables", nargs="+")
    p.add_argument("--formats", default="parquet",
                   help="comma-separated: parquet,orc,avro,vortex,lance,arrow, or 'all' (default parquet)")
    p.add_argument("--target-file-size", default="256MB", help="roll over to a new file at this size (default 256MB)")
    p.add_argument("--sort-by", metavar="COL1,COL2", help="sort rows before writing (tighter min/max stats)")
    _layout_args(p)
    p.set_defaults(func=cmd_export)

    p = sub.add_parser("register", help="Parquet files → Iceberg table (no data copied)")
    p.add_argument("tables", nargs="+")
    _layout_args(p)
    p.set_defaults(func=cmd_register)

    p = sub.add_parser("sync", help="export + register + verify")
    p.add_argument("tables", nargs="+")
    p.add_argument("--target-file-size", default="256MB")
    p.add_argument("--sort-by", metavar="COL1,COL2")
    p.add_argument("--no-verify", action="store_true")
    _layout_args(p)
    p.set_defaults(func=cmd_sync)

    p = sub.add_parser("verify", help="check every converted copy matches Postgres (counts, sums, min/max)")
    p.add_argument("tables", nargs="*", help="default: all converted tables")
    p.add_argument("--formats", help="only these targets, e.g. orc,iceberg (default: all)")
    p.set_defaults(func=cmd_verify)

    p = sub.add_parser("catalog", help="converted datasets with files, bytes, metadata and write time")
    p.add_argument("table", nargs="?")
    p.add_argument("--history", action="store_true", help="every conversion, not just the latest per format")
    p.set_defaults(func=cmd_catalog)

    p = sub.add_parser("tables", help="sizes in Postgres vs the lakehouse")
    p.set_defaults(func=cmd_tables)

    p = sub.add_parser("doctor", help="health score (0-100) and recommended fixes for lakehouse tables")
    p.add_argument("tables", nargs="*", help="default: all lakehouse tables")
    p.add_argument("--sort-key", metavar="COLUMN", help="column to judge clustering on (default: sort order, else partition column)")
    p.add_argument("--small-file-size", default="16MB", help="files under this are small (default 16MB)")
    p.add_argument("--retention", default="5d", help="snapshots older than this can be expired (default 5d)")
    p.add_argument("--json", action="store_true", help="machine-readable output")
    p.set_defaults(func=cmd_doctor)

    p = sub.add_parser("ui",help="open the comparison interface in your browser (extra options go to streamlit)")
    p.set_defaults(func=cmd_ui)

    args, extra = parser.parse_known_args(argv)
    if extra and args.command != "ui":
        parser.error(f"unrecognized arguments: {' '.join(extra)}")
    args.extra = extra
    try:
        args.func(args)
    except (ValueError, FileNotFoundError) as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(2)
