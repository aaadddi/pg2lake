#!/usr/bin/env python3
"""Put TPC-H test data in a database, by answering questions: where, how much, and what is needed to connect.

    uv run python scripts/load_tpch_cli.py

The data can go to a new test database in Docker, a Postgres or MySQL/MariaDB server, or a database pg2lake already knows:
the one in pg2lake.toml or the PG2LAKE_* variables, another settings file, or a connection saved in the interface.

Every question can be answered with an option instead, and with all of them it needs no terminal:

    uv run python scripts/load_tpch_cli.py --to docker --kind mysql --scale 1 --yes
    TPCH_PASSWORD=... uv run python scripts/load_tpch_cli.py --kind postgres --host db.example.com --scale 0.1 --yes
    uv run python scripts/load_tpch_cli.py --to settings --yes

Passwords are never saved or shown. Tables that already exist are only replaced if you say so, and only TPC-H's eight.
This file only asks: load_tpch.py loads and checks the data, test_database.py runs the Docker container.

Exit codes: 0 loaded and the counts match, or nothing to do; 1 the counts differ; 2 anything else went wrong.
"""

import argparse
import getpass
import os
import shlex
import sys
from pathlib import Path
from types import SimpleNamespace

import load_tpch
import test_database
from load_tpch import LoadError, say
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from pg2lake import sources
from pg2lake.connection import config, config_file, connections
from pg2lake.sources.mysql import source as mysql

LABELS = {"postgres": "Postgres", "mysql": "MySQL or MariaDB"}
PORTS = {"postgres": 5432, "mysql": 3306}
USERS = {"postgres": "postgres", "mysql": "root"}
NAME = "tpch"                       # schema or database for the tables, apart from the ones an app uses
ROWS_AT_SCALE_1 = 8_660_000
SIZES = {"Tiny": 0.01, "Small": 0.1, "Medium": 1.0, "Large": 10.0}


class Stop(Exception):
    """The user chose to do nothing."""


# ---------------------------------------------------------------- questions

def in_terminal() -> bool:
    """Whether there is someone to ask."""
    return sys.stdin.isatty()


def read(question: str, secret: bool = False) -> str:
    """One answer from the terminal. A secret isn't shown while typing."""
    try:
        return getpass.getpass(question) if secret else input(question).strip()
    except EOFError:
        raise LoadError("Nothing was entered") from None


def choose(question: str, answers: list[str], option: str, default: int = 1) -> int:
    """Let the user pick one by number; Enter takes number `default`. Returns its position, from 0."""
    if not in_terminal():
        raise LoadError(f"There is no terminal to ask in: use {option}")
    say(f"\n{question}")
    for i, answer in enumerate(answers, 1):
        say(f"  {i}. {answer}")
    while True:
        answer = read(f"Number [{default}]: ") or str(default)
        if answer.isdecimal() and 1 <= int(answer) <= len(answers):
            return int(answer) - 1
        say(f"Enter a number from 1 to {len(answers)}")


def ask(a, name: str, question: str, default="", again: bool = False, convert=str) -> None:
    """Fill in a.<name>, unless an option already did. `again` asks anyway, with the earlier answer as the default.
    Without a terminal the default is used, and it is an error if there is none."""
    given = getattr(a, name)
    if given is not None and not again:
        return
    default = given or default
    if not in_terminal():
        if not default:
            raise LoadError(f"There is no terminal to ask in: use --{name}")
        setattr(a, name, default)
        return
    while True:
        answer = read(f"{question}{f' [{default}]' if default else ''}: ") or default
        try:
            if answer:
                setattr(a, name, convert(answer))
                return
        except (ValueError, argparse.ArgumentTypeError):
            say("That isn't a valid answer")


def ask_password(again: bool) -> str:
    """The password from the environment, or typed. After a failed connection it is always typed."""
    known = os.environ.get(load_tpch.PASSWORD_VARIABLE, "")
    if not in_terminal() or (known and not again):
        return known
    return read("Password (not shown, Enter for none): ", secret=True)


def has_password(kind: str, dsn: str) -> bool:
    """Whether the address holds the database's password. The passphrase of a TLS key is something else."""
    return bool((conninfo_to_dict(dsn) if kind == "postgres" else mysql._parse(dsn)).get("password"))


def with_password(kind: str, dsn: str, password: str) -> str:
    """The address with this password instead of its own, or with none if it is empty."""
    if kind == "postgres":          # without_password() would also drop the passphrase of a TLS key
        bare = make_conninfo("", **{k: v for k, v in conninfo_to_dict(dsn).items() if k != "password"})
    else:
        bare = mysql.without_password(dsn)
    return config.build_dsn(bare, password, kind)


# ---------------------------------------------------------------- where

def port_number(text) -> int:
    """A port from 1 to 65535."""
    if not 1 <= int(text) <= 65535:
        raise ValueError
    return int(text)


def ask_kind(a) -> None:
    """Fill in a.kind; a URL given as the host says it already."""
    scheme = (a.host or "").partition("://")[0].lower() if "://" in (a.host or "") else ""
    if not a.kind and scheme:
        a.kind = "mysql" if scheme.split("+")[0] in ("mysql", "mariadb") else "postgres"
    if not a.kind:
        a.kind = list(LABELS)[choose("Which kind?", list(LABELS.values()), "--kind")]
    if a.kind == "mysql":
        refuse_unused(a, ("schema",), "it is for Postgres; use --database")


def refuse_unused(a, names: tuple[str, ...], why: str) -> None:
    """An option that wouldn't do anything is an error. It is forgotten, so that trying again can work."""
    unused = [n for n in names if getattr(a, n) is not None]
    for name in unused:
        setattr(a, name, None)
    if unused:
        raise LoadError(f"{', '.join(f'--{n}' for n in unused)} can't be used here: {why}")


def ask_place(a, again: bool, default: str = NAME) -> None:
    """The schema (Postgres) or database (MySQL) for the tables."""
    if a.kind == "postgres":
        ask(a, "schema", "Schema for the tables", default, again)
    else:
        ask(a, "database", "Database for the tables", default, again)


def ask_server(a, again: bool) -> SimpleNamespace:
    """A server's address and login, or a URL. `again`: the earlier answers didn't work."""
    ask_kind(a)
    if "://" in (a.host or "") and again:
        a.host = None               # it can hold a password: don't show it as the default
    ask(a, "host", "Host (or a full URL)", again=again)
    if "://" in a.host:
        refuse_unused(a, ("port", "user") + (("database",) if a.kind == "postgres" else ()), "the URL says it already")
        dsn = config.build_dsn(a.host, None, a.kind)
        if not has_password(a.kind, dsn):
            dsn = config.build_dsn(a.host, ask_password(again), a.kind)
        ask_place(a, again, sources.get(a.kind).schema_in(a.host) or NAME)
        return place(a, dsn)
    if "@" in a.host:
        a.host = None
        raise LoadError("The host can't have a login in it. Give only the server's name, or a full URL.")
    ask(a, "port", "Port", PORTS[a.kind], again, port_number)
    ask(a, "user", "User", USERS[a.kind], again)
    password = ask_password(again)
    if a.kind == "postgres":
        ask(a, "database", "Database (it must exist)", "postgres", again)
    ask_place(a, again)
    return place(a, password=password)


def place(a, dsn: str = "", password: str = "") -> SimpleNamespace:
    """The answers in the form load_tpch.py reads, with the password apart."""
    return SimpleNamespace(kind=a.kind, dsn=dsn, host=a.host, port=a.port, user=a.user, database=a.database,
                           schema=a.schema, tls=False, password=password)


def from_file(name: str) -> tuple[str, str]:
    """(kind, dsn) from another settings file. The PG2LAKE_* variables are about another database, so they don't count."""
    before = os.environ.get("PG2LAKE_CONFIG")
    os.environ["PG2LAKE_CONFIG"] = str(Path(name).expanduser())
    try:
        source = config_file.load(Path.cwd())["source"]
    finally:
        os.environ.pop("PG2LAKE_CONFIG")
        if before is not None:
            os.environ["PG2LAKE_CONFIG"] = before
    if not source.get("url"):
        raise LoadError(f"{name} has no url under [source]")
    kind = source.get("kind") or config.DEFAULT_KIND
    return kind, config.build_dsn(source["url"], source.get("password"), kind)


def saved_connections() -> tuple[list, str]:
    """The connections saved in the interface, or none and why they can't be read."""
    try:
        return [c for c in connections.load() if not c.archived], ""
    except ValueError as error:
        return [], str(error)


def in_use() -> tuple[tuple[str, str] | None, str]:
    """(kind, dsn) of the database pg2lake uses now and where that is set, or None and why not."""
    try:
        s = config.make_settings()
    except config.NoDatabase:
        return None, ""
    except ValueError as error:
        return None, str(error)
    where = "PG2LAKE_PG_DSN" if os.environ.get("PG2LAKE_PG_DSN") else config_file.path(Path.cwd()).name
    return (s.kind, s.dsn), f"{sources.LABELS[s.kind]} {config.describe(s)}, from {where}"


def choose_settings(a) -> tuple[str, str]:
    """(kind, dsn) of the database in use, a saved connection, or one in another settings file."""
    current, text = in_use()
    if current and not in_terminal():
        return current
    if text and not current:
        say(f"\nThe current settings can't be used: {text}")
    saved, problem = saved_connections()
    if problem:
        say(f"\nThe saved connections can't be used: {problem}")
    answers = [(text, current)] if current else []
    answers += [(f"{c.name} ({sources.LABELS[c.kind]}, saved in the interface)", (c.kind, c.dsn)) for c in saved]
    choice = choose("Which one?", [t for t, _ in answers] + ["Another settings file"], "--settings-file or --connection")
    if choice < len(answers):
        return answers[choice][1]
    ask(a, "settings_file", "Path of the settings file")
    return from_file(a.settings_file)


def named_connection(name: str) -> tuple[str, str]:
    """(kind, dsn) of the saved connection with this name."""
    saved, problem = saved_connections()
    if problem:
        raise LoadError(problem)
    named = [c for c in saved if c.name == name]
    if len(named) != 1:
        raise LoadError(f"There {'is no' if not named else 'is more than one'} saved connection called {name!r}. "
                        f"Saved: {', '.join(c.name for c in saved) or 'none'}")
    return named[0].kind, named[0].dsn


def ask_settings(a, again: bool) -> SimpleNamespace:
    """A database pg2lake already knows. Its password is asked if it has none, or if this one was tried already."""
    if again:
        a.settings_file = a.connection = None
    if a.settings_file:
        a.kind, dsn = from_file(a.settings_file)
    elif a.connection:
        a.kind, dsn = named_connection(a.connection)
    else:
        a.kind, dsn = choose_settings(a)
    refuse_unused(a, ("database",) if a.kind == "postgres" else ("schema",),
                  f"use --{'schema' if a.kind == 'postgres' else 'database'}")
    tried, a.tried = a.tried == dsn, dsn
    if tried or not has_password(a.kind, dsn):
        dsn = with_password(a.kind, dsn, ask_password(tried))
    ask_place(a, again)
    return place(a, dsn)


# ---------------------------------------------------------------- checks before loading

def connect(where: SimpleNamespace):
    """(target, the TPC-H tables it already has). An error never holds the password."""
    target = load_tpch.TARGETS[where.kind](where, where.password)
    try:
        return target, target.existing()
    except Exception as error:
        raise LoadError(f"Can't connect to {target.name}: {target.redact(str(error).strip())}") from None


def reach(a):
    """Ask where until a connection works: (answers, target, the TPC-H tables it already has)."""
    again = False
    while True:
        try:
            where = (ask_server if a.to == "server" else ask_settings)(a, again)
            target, found = connect(where)
            say(f"✓ Connected to {target.name}")
            return where, target, found
        except (LoadError, ValueError) as error:
            if not in_terminal():
                raise
            say(f"\n{error}\nTry again, or press Ctrl-C to stop.")
            again = True


def settle_existing(a, where, target, found, docker: bool = False):
    """Tables that are in the way: stop, use another place, or replace them. Returns (target, tables to replace)."""
    while found and not a.replace:
        say(f"\nAlready there: {', '.join(found)}")
        word = "schema" if where.kind == "postgres" else "database"
        if not in_terminal():
            raise LoadError(f"Nothing was changed. Use --replace to delete and reload them, or another --{word}.")
        # The Docker database is made for one place: test_database.py looks for its data there.
        answers = ["Stop, and leave them as they are", "Replace them"] + ([] if docker else [f"Use another {word}"])
        choice = choose("What now?", answers, "--replace")
        if choice == 0:
            raise Stop
        if choice == 1:
            break
        setattr(where, word, None)
        ask(where, word, f"{word.capitalize()} for the tables")
        target, found = connect(where)
    return target, found


def rows(scale: float) -> str:
    """About how many rows that is, in words."""
    count = ROWS_AT_SCALE_1 * scale
    return f"{count / 1e6:,.1f} million rows" if count >= 1e6 else f"{count / 1e3:,.0f} thousand rows"


def ask_scale(a) -> None:
    """How much data."""
    if a.scale is not None:
        return
    if not in_terminal():
        a.scale = SIZES["Small"]
        return
    # TPC-H's scale is the size of its data in GB as text. With its indexes, a database needs almost twice that.
    answers = [f"{name:<7} about {rows(scale)}, {f'{scale:g} GB' if scale >= 1 else f'{scale * 1000:g} MB'}"
               for name, scale in SIZES.items()]
    choice = choose("How much data?", answers + ["Another size"], "--scale", default=2)
    if choice < len(SIZES):
        a.scale = list(SIZES.values())[choice]
    else:
        ask(a, "scale", "Scale (1 is about 8.7 million rows, 1 GB)", convert=load_tpch.scale_factor)


def confirm(a, name: str, replacing: list[str]) -> None:
    """Show what is going to happen, and go on only after a yes."""
    say(f"\n8 tables, about {rows(a.scale)} → {name}")
    if replacing:
        say(f"This deletes and reloads: {', '.join(replacing)}")
    if a.yes:
        return
    if not in_terminal():
        raise LoadError("There is no terminal to ask in: add --yes to go ahead. Nothing was changed.")
    if read("Load it? [y/N]: ").lower() not in ("y", "yes"):
        raise Stop


# ---------------------------------------------------------------- loading

def fill(a, where, replacing: list[str]) -> int:
    """Load with load_tpch.py. Returns its exit code."""
    where.scale, where.replace = a.scale, bool(replacing)
    return load_tpch.run(where, where.password)


def to_docker(a) -> int:
    """The test database of test_database.py: a new one, or new data in the one that is there."""
    if a.host or a.user or a.database or a.schema:
        raise LoadError("--host, --user, --database and --schema are for a server, not for Docker")
    ask_kind(a)
    state = test_database.state(a.kind)
    if not state:
        ask_scale(a)
        confirm(a, f"a new {sources.LABELS[a.kind]} in Docker", [])
        test_database.up(a.kind, a.port, a.scale)
        return 0
    name = test_database.container(a.kind)
    if state != "running":
        say(f"Starting the container {name}...")
        test_database.docker("start", name)
    port = test_database.port_in_use(a.kind)
    if a.port and a.port != port:
        raise LoadError(f"The container {name} already exists, on port {port}. Leave --port out to use it.")
    found = test_database.wait_until_ready(a.kind, port)
    where = load_tpch.parser().parse_args(test_database.options(a.kind, port))
    where.password = test_database.PASSWORD
    say(f"\nThere is already a test database: the container {name}")
    target, replacing = settle_existing(a, where, None, found, docker=True)
    ask_scale(a)
    confirm(a, f"{sources.LABELS[a.kind]} in the container {name}", replacing)
    code = fill(a, where, replacing)
    if code == 0:
        test_database.show_how_to_use(a.kind, port)
    return code


def to_server(a) -> int:
    """A server, or a database from the settings."""
    where, target, found = reach(a)
    target, replacing = settle_existing(a, where, target, found)
    ask_scale(a)
    confirm(a, target.name, replacing)
    code = fill(a, where, replacing)
    if code == 0:
        bare = sources.get(where.kind).without_password(target.dsn)
        schema = where.schema if where.kind == "postgres" else where.database
        say(f"\nTo see the tables in pg2lake:\n\n    uv run pg2lake tables --kind {where.kind} --schema {shlex.quote(schema)} "
            f"--url {shlex.quote(bare)}{' -W' if has_password(where.kind, target.dsn) else ''}")
    return code


def parser() -> argparse.ArgumentParser:
    """The options. None has a default here: what is missing is asked."""
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--to", choices=["docker", "server", "settings"], help="where the data goes")
    p.add_argument("--kind", choices=LABELS, help="type of database; mysql is also for MariaDB")
    p.add_argument("--host", help="server to load into, or a full URL")
    p.add_argument("--port", type=port_number, help="the server's port, or the one a new Docker database gets")
    p.add_argument("--user", help="default: postgres or root")
    p.add_argument("--database", help="Postgres: an existing database (default: postgres). MySQL: for the tables (default: tpch)")
    p.add_argument("--schema", help="Postgres only: for the tables, created if needed (default: tpch)")
    p.add_argument("--settings-file", metavar="PATH", help="use the database in this pg2lake.toml")
    p.add_argument("--connection", metavar="NAME", help="use this connection saved in the interface")
    p.add_argument("--scale", type=load_tpch.scale_factor, help="amount of data: 1 is about 8.7 million rows (default: 0.1)")
    p.add_argument("--replace", action="store_true", help="delete TPC-H tables that already exist, and load them again")
    p.add_argument("--yes", action="store_true", help="don't ask for a yes before loading")
    return p


def main(argv=None) -> int:
    """Ask, load, and turn problems into one line. Returns the exit code."""
    p = parser()
    a = p.parse_args(argv)
    a.tried = None                  # the address from the settings that was tried last
    from_settings = a.settings_file or a.connection
    if a.settings_file and a.connection:
        p.error("use either --settings-file or --connection")
    if from_settings and a.to not in (None, "settings"):
        p.error("--settings-file and --connection go with --to settings")
    a.to = a.to or ("settings" if from_settings else "server" if a.host else None)
    if a.schema and a.kind == "mysql":
        p.error("--schema is for Postgres; use --database")
    try:
        if not a.to:
            a.to = ("docker", "server", "settings")[choose("Where should the test data go?", [
                "A test database in Docker", "A database server of mine", "A database from my pg2lake settings"], "--to")]
        if a.to == "settings" and (a.host or a.port or a.user or a.kind):
            p.error("--kind, --host, --port and --user can't change a database from the settings")
        return to_docker(a) if a.to == "docker" else to_server(a)
    except Stop:
        say("Nothing was changed.")
        return 0
    except KeyboardInterrupt:
        print("\nStopped.", file=sys.stderr)
        return 2
    except (LoadError, test_database.DockerError, ValueError, OSError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return getattr(error, "code", 2)


if __name__ == "__main__":
    sys.exit(main())
