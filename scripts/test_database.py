#!/usr/bin/env python3
"""A disposable database in Docker, filled with test data, so pg2lake can be tried without a real one.

    uv run python scripts/test_database.py up              # Postgres 17 with the eight TPC-H tables, about 870,000 rows
    uv run python scripts/test_database.py up mysql        # the same tables in MySQL 8.4
    uv run python scripts/test_database.py up --scale 1    # ten times the data
    uv run python scripts/test_database.py down            # delete the container and its data (also: down mysql)

It only touches containers it created itself, and they can only be reached from this computer. The Postgres one is set up
for replication too. To fill a database of your own instead, use load_tpch.py.
"""

import argparse
import os
import subprocess
import sys
import time
from dataclasses import dataclass

import load_tpch

LABEL = "pg2lake.test-database"
PASSWORD = "pg2lake"            # a throwaway database on this computer: nothing to protect
START_SECONDS = 120


class DockerError(Exception):
    """A problem to show the user as one line, without a traceback. `code` is load_tpch.py's exit code, if it failed."""

    def __init__(self, text: str, code: int = 2):
        super().__init__(text)
        self.code = code


@dataclass(frozen=True)
class Database:
    """One kind of test database: its image, its ports, and how to reach it."""

    image: str
    inside: int                 # the port in the container
    port: int                   # the port on this computer
    environment: str
    arguments: tuple[str, ...]
    load: tuple[str, ...]       # options for load_tpch.py
    url: str
    schema: str


DATABASES = {
    "postgres": Database("postgres:17", 5432, 5433, "POSTGRES_PASSWORD", ("-c", "wal_level=logical"), ("--schema", "public"),
                         "postgresql://postgres:{password}@127.0.0.1:{port}/postgres", "public"),
    "mysql": Database("mysql:8.4", 3306, 3307, "MYSQL_ROOT_PASSWORD", (), ("--database", "tpch"),
                      "mysql://root:{password}@127.0.0.1:{port}/tpch", "tpch"),
}


def container(kind: str) -> str:
    """The container's name."""
    return f"pg2lake-test-{kind}"


def docker(*args: str) -> str:
    """Run a docker command and return what it printed."""
    try:
        done = subprocess.run(["docker", *args], capture_output=True, text=True)
    except FileNotFoundError:
        raise DockerError("Docker is not installed: https://docs.docker.com/get-started/get-docker/") from None
    if done.returncode:
        raise DockerError(done.stderr.strip() or f"docker {args[0]} failed")
    return done.stdout.strip()


def state(kind: str) -> str:
    """The container's state, or '' if there is none. Refuses one that this script didn't create."""
    try:
        docker("version", "--format", "{{.Server.Version}}")
    except DockerError as error:
        raise DockerError(f"Docker isn't running. Start it and try again. ({str(error).splitlines()[0]})") from None
    name = container(kind)
    if not docker("ps", "-a", "--filter", f"name=^/{name}$", "--format", "{{.Names}}"):
        return ""
    found, _, label = docker("inspect", name, "--format",
                             f'{{{{.State.Status}}}} {{{{index .Config.Labels "{LABEL}"}}}}').partition(" ")
    if label != "1":
        raise DockerError(f"There is already a container called {name} that this script didn't create. Nothing was changed.")
    return found


def options(kind: str, port: int, *more: str) -> list[str]:
    """The options that point load_tpch.py at the container."""
    return [kind, "--host", "127.0.0.1", "--port", str(port), *DATABASES[kind].load, *more]


def port_in_use(kind: str) -> int:
    """The port on this computer of the running container."""
    return int(docker("port", container(kind), f"{DATABASES[kind].inside}/tcp").splitlines()[0].rsplit(":", 1)[1])


def wait_until_ready(kind: str, port: int) -> list[str]:
    """Wait until the database answers. Returns the TPC-H tables it already has."""
    deadline = time.monotonic() + START_SECONDS
    while True:
        try:
            return load_tpch.TARGETS[kind](load_tpch.parser().parse_args(options(kind, port)), PASSWORD).existing()
        except Exception as error:
            if time.monotonic() > deadline:
                raise DockerError(f"The database didn't start within {START_SECONDS} s. "
                                  f"See: docker logs {container(kind)}") from error
            time.sleep(1)


def create(kind: str, port: int) -> None:
    """Start a new container. The image is downloaded the first time."""
    db = DATABASES[kind]
    load_tpch.say(f"Starting {db.image} in Docker (the first time, this downloads it)...")
    try:
        docker("run", "-d", "--name", container(kind), "--label", f"{LABEL}=1", "-e", f"{db.environment}={PASSWORD}",
               "-p", f"127.0.0.1:{port}:{db.inside}", db.image, *db.arguments)
    except DockerError as error:
        if state(kind):         # created, but it couldn't start
            docker("rm", "-f", "-v", container(kind))
        if "port" in str(error).lower():
            raise DockerError(f"Port {port} is already in use. Choose another one with --port.") from None
        raise


def up(kind: str, port: int | None, scale: float) -> None:
    """Start the database, fill it if it is new, and say how to use it."""
    now = state(kind)
    if not now:
        create(kind, port or DATABASES[kind].port)
    elif now != "running":
        docker("start", container(kind))
    port = port_in_use(kind)
    try:
        found = wait_until_ready(kind, port)
        if not found:
            os.environ[load_tpch.PASSWORD_VARIABLE] = PASSWORD
            if code := load_tpch.main(options(kind, port, "--scale", str(scale))):
                raise DockerError("The test data couldn't be loaded.", code)
        else:
            load_tpch.say("It already has its test data. For a fresh start, use `down` and then `up`.")
    except BaseException:
        if not now:             # don't leave a half-filled database behind
            docker("rm", "-f", "-v", container(kind))
        raise
    show_how_to_use(kind, port)


def show_how_to_use(kind: str, port: int) -> None:
    """The settings that point pg2lake at the database, and what to try first."""
    db = DATABASES[kind]
    url = db.url.format(password=PASSWORD, port=port)
    load_tpch.say(f"""
Your test database is ready. Point pg2lake at it, in this terminal:

    export PG2LAKE_KIND={kind} PG2LAKE_PG_DSN={url} PG2LAKE_PG_SCHEMA={db.schema}
    uv run pg2lake tables

In the interface (`uv run pg2lake ui`), choose New connection and give this URL: {url}
Delete it when you are done: uv run python scripts/test_database.py down{'' if kind == 'postgres' else ' ' + kind}""")


def down(kind: str) -> None:
    """Delete the container and its data. Copies that pg2lake made stay."""
    if not state(kind):
        load_tpch.say(f"There is no {kind} test database.")
        return
    docker("rm", "-f", "-v", container(kind))
    load_tpch.say(f"Deleted the {kind} test database. Copies made from it are still in pg2lake-data/.")


def main(argv=None) -> int:
    """Read the options and run. Returns the exit code."""
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("action", choices=["up", "down"])
    p.add_argument("kind", nargs="?", choices=DATABASES, default="postgres", help="default: postgres")
    p.add_argument("--port", type=int, help="port on this computer (default: 5433 for Postgres, 3307 for MySQL)")
    p.add_argument("--scale", type=load_tpch.scale_factor, default=0.1, help="amount of data (default: 0.1, about 870,000 rows)")
    a = p.parse_args(argv)
    try:
        up(a.kind, a.port, a.scale) if a.action == "up" else down(a.kind)
    except DockerError as error:
        print(f"Error: {error}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("Stopped.", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
