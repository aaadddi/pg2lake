"""`pg2lake convert`, `register` and `sync`: making copies."""

import argparse
import sys

from ..formatting import human
from .common import get_settings
from .verify import cmd_verify


def _layout_args(p: argparse.ArgumentParser) -> None:
    """Add the shared layout options (partitions, sorting, file size) to a subcommand."""
    p.add_argument("--partition-by", metavar="COLUMN", help="date/time column to partition on, or 'none' (default: the doctor's repaired "
                                                          "layout if there is one, else none)")
    p.add_argument(
        "--transform", choices=["year", "month", "day", "identity"],
        help="how to bucket the partition column (default: month)",
    )
    p.add_argument("--sort-by", metavar="COL1,COL2", help="sort rows before writing (tighter min/max stats), or 'none'")
    p.add_argument("--target-file-size", help="roll over to a new file at this size (default 256MB)")


def _folder_arg(p: argparse.ArgumentParser) -> None:
    """Add --folder, where to keep the copies, to a subcommand."""
    p.add_argument("--folder", default="", help="full path of the folder to keep the copies in, or "
                                                "s3://bucket/folder (default: where they are now, or the project's out/)")


def cmd_export(args) -> None:
    """`pg2lake convert`: make the copies. Exit code 1 if an Iceberg or Delta table couldn't be registered again."""
    results = make_copies(args)
    if any(r.not_registered for r in results):
        sys.exit(1)


def make_copies(args) -> list:
    """Each table x each format, then print rows, sizes and the ratio to Postgres. Returns the ExportResults."""
    from .. import sources
    from ..copies.destination import formats_for
    from ..copies.export import export_table
    from ..copies.formats import get_format, parse_formats
    from ..copies.layout import NONE
    from ..copies.tableformats import TABLE_FORMATS

    s = get_settings()
    fmts = parse_formats(getattr(args, "formats", None) or "parquet")
    fmts, left_out = formats_for(args.folder, fmts) if args.formats == "all" else (fmts, [])
    if left_out:
        print(f"Leaving out {', '.join(left_out)}: can't be kept in S3")
    results = []
    for table in args.tables:
        for fmt in fmts:
            # Partitioning is Parquet-only for now; other formats get the same rows, sorted, unpartitioned.
            part = args.partition_by if get_format(fmt).supports_partitioning else None
            skipped = args.partition_by not in (None, NONE) and not part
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
            note = " (partitioning skipped: parquet only)" if skipped else ""
            print(f"✓ {table} → {fmt} in {r.seconds:.1f}s → {r.dest}{note}")
            print(f"   rows          {r.rows:,}")
            for col, note in r.conversions.items():
                print(f"   converted     {col}: {note}")
            print(f"   {sources.LABELS[s.kind]} size {human(r.pg_total_bytes)} (table {human(r.pg_table_bytes)})")
            print(f"   data          {human(r.bytes)} in {r.files} files (avg {human(avg)})  → {ratio:.1f}× smaller")
            if r.metadata_files:
                print(f"   metadata      {human(r.metadata_bytes)} in {r.metadata_files} files")
            if r.layout_note:
                print(f"   layout        {r.layout_note}")
            if r.registered:
                print(f"   registered    {' and '.join(TABLE_FORMATS[tf] for tf in r.registered)} again, over the new files")
            if r.left_as_is:
                print(f"   not updated   {' and '.join(TABLE_FORMATS[tf] for tf in r.left_as_is)}: can't be made from a copy in S3 yet")
            for tf, why in r.not_registered.items():
                print(f"   ✗ couldn't register {TABLE_FORMATS[tf]} again: {why}")
            results.append(r)
    return results


def _table_formats(text: str) -> list[str]:
    """--as value ("iceberg,delta" or "all") -> a list of registrable table formats."""
    from ..copies.tableformats import parse_registrable

    return parse_registrable(text)


def cmd_register(args) -> None:
    """`pg2lake register`: the latest Parquet copy -> Iceberg and/or Delta (metadata only)."""
    _register([(table, tf) for table in args.tables for tf in _table_formats(args.as_)], args.replace)


def _register(jobs: list[tuple[str, str]], replace: bool = False) -> None:
    """Register each (table, table format) and say what was done."""
    from ..copies.tableformats import TABLE_FORMATS, register

    s = get_settings()
    for table, tf in jobs:
        r = register(s, table, tf, replace)
        if r.kept:
            print(f"✓ kept {table} in {TABLE_FORMATS[tf]}: the doctor repaired it, and it is up to date with the Parquet copy")
            print("   --replace goes back to the Parquet copy's files and deletes the repaired ones")
        else:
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
    wanted = _table_formats(args.as_)
    made = make_copies(args)          # also registers again what was registered before
    _register([(r.table, tf) for r in made for tf in wanted if tf not in r.registered])
    if not args.no_verify:
        cmd_verify(argparse.Namespace(tables=args.tables, formats=",".join(["parquet", *wanted]),
                                      engines="duckdb", replication=None, timeout="60s", just_made=True))
    if any(set(r.not_registered) - set(wanted) for r in made):
        sys.exit(1)


def add_commands(sub) -> None:
    """Add `convert`, `register` and `sync` to the parser."""
    p = sub.add_parser("convert", aliases=["export"], help="Postgres table(s) → files in out/<format>/<table>/")
    p.add_argument("tables", nargs="+")
    p.add_argument("--formats", default="parquet",
                   help="comma-separated: parquet,orc,avro,vortex,lance,arrow, or 'all' (default parquet)")
    _layout_args(p)
    _folder_arg(p)
    p.set_defaults(func=cmd_export)

    p = sub.add_parser("register", help="Parquet copy → Iceberg and/or Delta table (no data copied)")
    p.add_argument("tables", nargs="+")
    p.add_argument("--as", dest="as_", default="iceberg", help="iceberg, delta, or all (default iceberg)")
    p.add_argument("--replace", action="store_true",
                   help="also replace an Iceberg table that the doctor repaired: back to the Parquet copy's files")
    p.set_defaults(func=cmd_register)

    p = sub.add_parser("sync", help="convert to Parquet + register + verify")
    p.add_argument("tables", nargs="+")
    p.add_argument("--as", dest="as_", default="iceberg", help="iceberg, delta, or all (default iceberg)")
    p.add_argument("--no-verify", action="store_true")
    _layout_args(p)
    _folder_arg(p)
    p.set_defaults(func=cmd_sync)
