"""`pg2lake catalog`, `storage` and `tables`: which copies there are, and their size."""

import sys

from ..formatting import counted, human
from .common import get_settings


def cmd_catalog(args) -> None:
    """`pg2lake catalog`: converted datasets with files, bytes, metadata and write time, then the
    Iceberg / Delta state of each table. --history lists superseded conversions too.
    """
    from ..copies import catalog

    s = get_settings()
    rows = catalog.history(s.warehouse, args.table) if args.history else catalog.current(s.warehouse, args.table)
    if not rows:
        print("Catalog is empty. Run `pg2lake convert TABLE` first.")
        return
    print(f"{'table':<12}{'format':<9}{'rows':>12}{'files':>7}{'data':>11}{'avg file':>11}"
          f"{'meta files':>11}{'meta':>10}{'write s':>9}{'vs pg':>8}")
    for c in rows:
        avg = c.data_bytes / c.data_files if c.data_files else 0
        ratio = f"{c.pg_total_bytes / c.data_bytes:.1f}×" if c.pg_total_bytes and c.data_bytes else ""
        print(f"{c.source_table:<12}{c.format:<9}{c.rows:>12,}{c.data_files:>7}{human(c.data_bytes):>11}"
              f"{human(avg):>11}{c.metadata_files:>11}{human(c.metadata_bytes):>10}{c.write_seconds:>9.1f}"
              f"{ratio:>8}")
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
        print("Nothing converted yet. Run `pg2lake convert TABLE` first.")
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
    from ..connection import workspaces
    from ..copies import dropped, lakehouse

    s = get_settings()
    lake: dict[str, list] = {}
    for target, table, _ in lakehouse.every_version(s):
        lake.setdefault(table, []).append(workspaces.of_target(s, target))
    print(f"{'table':<16}{'source':>12}{'lakehouse':>12}{'files':>7}{'ratio':>8}  partitioning")
    for table in sources.list_tables(s):
        p = sources.table_stats(s, table)
        for workspace in lake.get(table, []):
            l, name = lakehouse.table_stats(workspace, table), workspaces.name_of(workspace)
            ratio = p["total_bytes"] / l["bytes"] if l["bytes"] else 0
            print(f"{table:<16}{human(p['total_bytes']):>12}{human(l['bytes']):>12}{l['files']:>7}{ratio:>7.1f}×  {l['partitioning']}"
                  + ("" if name == workspaces.MAIN else f"  (replication {name})"))
        if table not in lake:
            print(f"{table:<16}{human(p['total_bytes']):>12}{'—':>12}{'':>7}{'':>8}  (not in lakehouse)")
    if left := dropped.waiting_in_s3(s):
        print(f"\n{counted(left, 'old copy', 'old copies')} in S3, in formats pg2lake no longer has, will be deleted the next time you use S3 with pg2lake.")


def add_commands(sub) -> None:
    """Add `catalog`, `storage` and `tables` to the parser."""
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
