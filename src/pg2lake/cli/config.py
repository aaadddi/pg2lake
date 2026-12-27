"""`pg2lake config`: show the settings in use, or create the settings file."""

import os

from .. import sources
from ..connection import config, config_file
from ..connection.config import Settings
from .common import get_settings


def create() -> None:
    """`pg2lake config --init`."""
    file = config_file.create(config._START_DIR)
    print(f"✓ Created {file}\n  Fill in the url and password under [source], then run: pg2lake config\n"
          f"  It can hold a password, so keep it out of Git: add {file.name} to .gitignore")


def show() -> None:
    """`pg2lake config`: where the settings come from and what they are, without the password."""
    file = config_file.path(config._START_DIR)
    print(f"settings file  {file if file.exists() else f'none ({file}; create it with: pg2lake config --init)'}")
    if file.exists() and config_file.others_can_read(file):
        print(f"               other users of this computer can read it. To stop that: chmod 600 {file}")
    if names := sorted(k for k, v in os.environ.items() if k.startswith("PG2LAKE_") and v
                       and not k.startswith("PG2LAKE_TEST_")):
        print(f"environment    {', '.join(names)}")
    s: Settings = get_settings()
    has_password = sources.get(s.kind).without_password(s.dsn) != s.dsn
    for label, value in (("source", f"{sources.LABELS[s.kind]} {config.describe(s)}"), ("schema", s.schema),
                         ("password", "set" if has_password else "not set"), ("copies", s.out_dir),
                         ("warehouse", s.warehouse), ("S3 login", _s3_login()),
                         ("Spark", config.spark_url())):
        print(f"{label:<14} {value}")


def _s3_login() -> str:
    """Which S3 login is used, without any key."""
    found = config.s3_login()
    if found.get("profile"):
        return f"the AWS login {found['profile']!r}"
    return "keys set" if found.get("access_key_id") else "AWS's own (~/.aws)"


def cmd_config(args) -> None:
    """`pg2lake config`: show the settings in use, or create the settings file."""
    if args.init:
        create()
    else:
        show()


def add_commands(sub) -> None:
    """Add `config` to the parser."""
    p = sub.add_parser("config", help="show the settings in use, or create the settings file (pg2lake.toml)")
    p.add_argument("--init", action="store_true", help="create pg2lake.toml from the template, for you to fill in")
    p.set_defaults(func=cmd_config)
