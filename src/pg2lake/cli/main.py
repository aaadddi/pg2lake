"""The `pg2lake` command: puts the commands of the other modules together, and runs the one asked for.

Every module here has add_commands(sub), which adds its commands and their options. Imports of the heavier modules
happen inside each command, so `pg2lake --help` stays fast.
Exit codes: 0 ok, 1 a check failed (verify / query mismatch), 2 bad input, 3 verify ran out of time: try again,
4 verify found copies that are intact, but older than the source.
"""

import argparse
import sys

from .. import sources
from ..connection.config import describe
from ..sources import logs
from . import bench, cdc, config, convert, maintenance, overview, query, s3, ui, verify
from .common import CONNECTION, get_settings

COMMANDS = (convert, verify, overview, maintenance, query, bench, cdc, s3, config, ui)       # in the order --help lists them


def _connection_args(sub) -> None:
    """Add the options that choose the database to every command."""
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


def main(argv: list[str] | None = None) -> None:
    """Entry point (the `pg2lake` script). Bad input (ValueError, missing file) exits 2 with a
    one-line error instead of a traceback.
    """
    parser = argparse.ArgumentParser(prog="pg2lake", description="Move Postgres tables into a healthy Iceberg lakehouse.")
    sub = parser.add_subparsers(dest="command", required=True)
    for module in COMMANDS:
        module.add_commands(sub)
    _connection_args(sub)

    args, extra = parser.parse_known_args(argv)
    if extra and args.command != "ui":
        parser.error(f"unrecognized arguments: {' '.join(extra)}")
    args.extra = extra
    import psycopg

    CONNECTION.clear()
    try:
        if args.ask_password:
            import getpass

            CONNECTION["password"] = getpass.getpass("Database password: ")
        CONNECTION.update(url=args.url, schema=args.schema, home=args.home, kind=args.kind)
        args.func(args)
    except (ValueError, FileNotFoundError, ConnectionError, ImportError) as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(2)
    except Exception as e:
        try:
            s = get_settings()
            unreachable = (psycopg.OperationalError, *(logs.of(s).CONNECTION_ERRORS if s.kind == "mysql" else ()))
        except Exception:                                 # without a database, it isn't about reaching one
            raise e from None
        if not isinstance(e, unreachable):
            raise
        label = sources.LABELS.get(s.kind, s.kind)
        said = str(e.args[-1] if s.kind == "mysql" and e.args else e).strip()
        reason = said.splitlines()[0] if said else type(e).__name__          # MySQL's can be empty
        print(f"error: can't reach {label} at {describe(s)}: {reason}\n"
              "Pass --url postgresql://user@host:5432/dbname (and -W to type the password).", file=sys.stderr)
        sys.exit(2)
    finally:
        CONNECTION.clear()
