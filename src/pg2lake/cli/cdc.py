"""`pg2lake cdc`: its options. What each action does is in cdc_actions.py, imported only when it runs."""

from .common import get_settings


def cmd_cdc(args) -> None:
    """`pg2lake cdc ...`: keep Iceberg copies up to date from the database's log (see cdc_actions.py)."""
    from . import cdc_actions

    cdc_actions.run(get_settings(), args)


def add_commands(sub) -> None:
    """Add `cdc` to the parser."""
    p = sub.add_parser("cdc", help="keep Iceberg copies up to date from Postgres's or MySQL's log (see docs/cdc.md)")
    p.add_argument("action", choices=["check", "init", "run", "status", "snapshot", "history", "changes", "set", "move", "drop", "list"],
                   help="check: is the database ready; init: prepare it and take the first snapshot; run: apply "
                        "changes on a schedule; status: position, log kept and warnings; snapshot: take a manual one; "
                        "history: list snapshots; changes: list a table's changes; set: change the schedule; "
                        "move: keep the tables in another folder from now on; "
                        "drop: stop replicating, keep the copies; list: every replication and how it is doing")
    p.add_argument("tables", nargs="*", help="for check (default: all), init and changes")
    p.add_argument("--replication", metavar="NAME", help="which one, if there are several. With init: a name for a new one, such as "
                                                         "backup (default: main)")
    p.add_argument("--publication", metavar="NAME", default="", help="check, init (Postgres): use this publication, which an administrator "
                                                                     "made. pg2lake then needs only SELECT and REPLICATION")
    p.add_argument("--format", default="iceberg", help="init: only iceberg for now")
    p.add_argument("--destination", default="", help="init: local or s3 (default: what --folder says)")
    p.add_argument("--folder", default="", help="init, move: where to write the tables: a full path, or s3://bucket/folder "
                                               "(default for init: the project's warehouse/)")
    p.add_argument("--every", help="init, set, move: how often `cdc run` takes a snapshot (default 60s, or 5m to S3)")
    p.add_argument("--retention", help="init, set: how long past data can be opened (default 1h)")
    p.add_argument("--history", help="init, set: how long snapshots and changes stay listed (default 30d)")
    p.add_argument("--log-limit", metavar="SIZE", help="init, set (MySQL): the disk space that changes may take on this computer "
                                                         "until they are applied (default 2GB)")
    p.add_argument("--copy-again-every", metavar="TIME", help="init, set (MySQL): a table that foreign keys changed without a trace in "
                                                               "MySQL's log is copied again at most this often (default 1h)")
    p.add_argument("--watch-sessions-every", metavar="TIME", help="init, set (MySQL): how often to look for sessions that turned MySQL's "
                                                                   "logging off (default 1s)")
    p.add_argument("--name", default="", help="snapshot: a name for it")
    p.add_argument("--snapshot", type=int, metavar="ID", help="changes: only those of this snapshot")
    p.add_argument("--key", help="changes: only the row with this primary key value")
    p.add_argument("--limit", type=int, default=50, help="history, changes: how many to list (default 50)")
    p.add_argument("--target-file-size", help="init: smaller files make updates cheaper (default 64MB, or 32MB in S3)")
    p.add_argument("--replace", action="store_true", help="init: replace existing Iceberg tables of the same name")
    p.add_argument("--delete-old", action="store_true", help="move: delete the old files afterwards. Rows of earlier "
                                                             "snapshots are then gone for good")
    p.add_argument("--dry-run", action="store_true", help="move: only show what would be copied")
    p.add_argument("--force", action="store_true", help="drop: also if another copy of this project has gone on with the "
                                                        "replication. It ends there too")
    p.add_argument("--once", action="store_true", help="run: catch up once and exit")
    p.set_defaults(func=cmd_cdc)
