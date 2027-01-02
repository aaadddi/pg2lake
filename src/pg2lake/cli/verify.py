"""`pg2lake verify` and `checks`: is every copy identical to the source, and what earlier checks found."""

import sys

from .. import sources
from .common import get_settings, open_engines_named, parse_targets


def cmd_verify(args) -> None:
    """`pg2lake verify`: every engine x copy against the source, row by row and by totals (verify_all).

    Prints one line per pair; exits 1 if any copy differs, fails, or was left out as broken, and 3 if the only problem is
    that a replicated table couldn't be brought up to date within --timeout, or 4 if it is that the source changed after
    copies were made. sync has just made them, so there that is no failure.
    """
    from ..connection import workspaces
    from ..connection.config import describe
    from ..copies import lakehouse
    from ..copies.details import locations
    from ..maintenance.health import parse_duration
    from ..query.runner import all_keys, split_key, target_label, verify_all
    from ..verify.rowcheck import OUTDATED, WAITING

    s = get_settings()
    if args.replication:
        if args.formats:
            raise ValueError("Use --replication or --formats, not both: the copy of a replication called backup is the format iceberg@backup")
        if args.replication not in (known := [name for name, w in workspaces.every(s).items() if lakehouse.versions(w)]):
            raise ValueError(f"There is no replication called {args.replication}. There are: {', '.join(known) or 'none'}")
        args.formats = workspaces.target_of(workspaces.workspace(s, args.replication))
    engines = open_engines_named(args.engines)
    wanted = parse_targets(args.formats)
    failed = waiting = outdated = False
    for eng in engines.values():
        for name, why in eng.problems.items():
            if wanted is not None and name.split(".", 1)[0] not in wanted:
                continue
            print(f"✗ {name} [{eng.label}]: {why}")
            failed = True
    tables = args.tables or sorted({t for e in engines.values() for ts in e.targets.values() for t in ts})
    if tables:
        print(f"Source: {sources.LABELS[s.kind]}, {describe(s)}")
    for table in tables:
        where = locations(s, table)
        keys = [k for k in all_keys(engines, table) if wanted is None or split_key(k)[1] in wanted]
        for r in verify_all(s, engines, table, keys, parse_duration(args.timeout)):
            print(f"{r.symbol} {table} [{target_label(r.key)}]: {r.detail} In {where.get(split_key(r.key)[1], 'an unknown place')}")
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
                print(f"    {target_label(r['key'])}{' in ' + r['location'] if r.get('location') else ''}: {r['message']}")


def add_commands(sub) -> None:
    """Add `verify` and `checks` to the parser."""
    p = sub.add_parser("verify", help="check every converted copy matches the source, row by row")
    p.add_argument("tables", nargs="*", help="default: all converted tables")
    p.add_argument("--formats", help="only these copies, e.g. parquet,iceberg,delta (default: all, also those in S3)")
    p.add_argument("--replication", metavar="NAME", help="only the copy of this replication (see `pg2lake cdc list`)")
    p.add_argument("--engines", default="all", help="duckdb, clickhouse, spark, or all (default: all available)")
    p.add_argument("--timeout", default="60s", help="how long to wait for a replicated table to be up to date, e.g. 5m "
                                                    "(default 60s)")
    p.set_defaults(func=cmd_verify, just_made=False)

    p = sub.add_parser("checks", help="earlier results of verify, newest first")
    p.add_argument("table", nargs="?")
    p.add_argument("--limit", type=int, default=20, help="how many to show (default 20)")
    p.set_defaults(func=cmd_checks)
