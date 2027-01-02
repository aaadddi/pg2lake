"""`pg2lake maintenance`: the health of Iceberg tables, and fixing it."""

import sys

from ..formatting import human
from .common import get_settings

OLD_NAME = "doctor"          # still works until the first release on PyPI


def cmd_maintenance(args) -> None:
    """`pg2lake maintenance`: health score and recommendations for each Iceberg table (text or --json)."""
    import json

    from ..connection import workspaces
    from ..copies import lakehouse
    from ..maintenance import health

    if args.command == OLD_NAME:                          # stderr, so that --json stays valid
        print(f"note: `pg2lake {OLD_NAME}` is now `pg2lake maintenance`; the old name will be removed", file=sys.stderr)
    s = get_settings()
    everywhere = [(workspaces.of_target(s, target), table) for target, table, _ in lakehouse.every_version(s)
                  if args.replication in (None, workspaces.name_of(workspaces.of_target(s, target)))]
    tables = [(w, t) for w, t in everywhere if not args.tables or t in args.tables]
    tables += [(workspaces.workspace(s, args.replication or workspaces.MAIN), t) for t in args.tables or ()
               if t not in {name for _, name in tables}]             # open_table says that it doesn't exist
    if not tables and not args.json:
        print("No Iceberg tables yet. Make one with `pg2lake sync TABLE`.")
        return
    reports = []
    for workspace, table in tables:
        facts = health.gather(lakehouse.open_table(workspace, table), name=table)
        reports.append(health.diagnose(
            facts,
            sort_key=args.sort_key,
            small_file_size=health.parse_size(args.small_file_size),
            retention_s=health.parse_duration(args.retention),
        ))
    if args.json:
        if args.apply:
            raise ValueError("--apply prints a human report; run it without --json")
        print(json.dumps([r.to_dict() | {"replication": workspaces.name_of(w)} for r, (w, _) in zip(reports, tables)],
                         indent=2, default=str))
        return

    marks = {"ok": "✓", "warn": "!", "bad": "✗"}
    for r, (workspace, _) in zip(reports, tables):
        o, name = r.overview, workspaces.name_of(workspace)
        print(f"{r.table}{'' if name == workspaces.MAIN else f' ({name})'}: {r.score}/100   {o['rows']:,} rows, {o['data_files']} files, {human(o['bytes'])}, "
              f"partitioning {o['partitioning']}, sort order {o['sort_order']}")
        for c in r.checks:
            pts = f"-{c.penalty:4.1f}/{c.weight:<2}" if c.weight else "   n/a  "
            print(f"  {marks[c.status]} {c.title:<14}{pts}  {c.summary}")
        if r.recommendations:
            print("  recommendations:")
            for i, rec in enumerate(r.recommendations, 1):
                print(f"    {i}. {rec}")
        if args.apply or args.dry_run:
            _apply(workspace, r, args)
        print()


def _apply(s, report, args) -> None:
    """--dry-run: print the plan. --apply: run it, then print before → after and the proof."""
    from ..copies import lakehouse
    from ..maintenance import health, repair

    tbl = lakehouse.open_table(s, report.table)
    facts = health.gather(tbl, name=report.table)
    retention = health.parse_duration(args.retention)
    small = health.parse_size(args.small_file_size)
    actions = repair.plan(facts, report, retention_s=retention, small_file_size=small,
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
    res = repair.apply(s, report.table, actions, small_file_size=small, retention_s=retention,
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


def add_commands(sub) -> None:
    """Add `maintenance`, and its old name `doctor`, to the parser."""
    p = sub.add_parser("maintenance", aliases=[OLD_NAME],
                       help=f"health score (0-100) and recommended fixes for lakehouse tables (`{OLD_NAME}` is its old name)")
    p.add_argument("tables", nargs="*", help="default: all lakehouse tables")
    p.add_argument("--replication", metavar="NAME", help="only the tables of this replication (default: all)")
    p.add_argument("--sort-key", metavar="COLUMN", help="column to judge clustering on (default: sort order, else partition column)")
    p.add_argument("--small-file-size", default="16MB", help="files under this are small (default 16MB)")
    p.add_argument("--retention", default="5d", help="snapshots older than this can be expired (default 5d)")
    p.add_argument("--json", action="store_true", help="machine-readable output")
    p.add_argument("--dry-run", action="store_true", help="show what --apply would do, change nothing")
    p.add_argument("--apply", action="store_true",
                   help="fix it: rewrite (compact, repartition, sort), expire snapshots, remove orphans; "
                        "data verified identical, else rolled back")
    p.add_argument("--target-file-size", help="file size for the rewrite (default: the table's, 256MB)")
    p.set_defaults(func=cmd_maintenance)
