"""`pg2lake convert`, `register` and `sync`: making copies."""

import argparse

from ..formatting import human
from .common import get_settings
from .verify import cmd_verify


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
                                      engines="duckdb", replication=None, timeout="60s", just_made=True))


def add_commands(sub) -> None:
    """Add `convert`, `register` and `sync` to the parser."""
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
