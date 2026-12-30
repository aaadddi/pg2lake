#!/usr/bin/env python3
"""Fill a Postgres, MySQL/MariaDB or MongoDB database with the eight TPC-H tables, as test data.

No database to fill? `uv run python scripts/test_database.py up` starts one in Docker and fills it.
To be asked for everything instead of giving options: `uv run python scripts/load_tpch_cli.py`.

    export TPCH_PASSWORD=...        # or -W to be asked for it

    uv run python scripts/load_tpch.py postgres --host localhost --database postgres --schema tpch
    uv run python scripts/load_tpch.py mysql --host db.example.com --user admin --database tpch --scale 1
    uv run --extra mongodb python scripts/load_tpch.py mongodb --host localhost --user root --database tpch

DuckDB generates the data (scale 0.1 is about 870,000 rows, scale 1 about 8.7 million) and it is the same every time.
Above scale 1 it does so in parts of about scale 1, each loaded and deleted before the next, so a large scale needs little
memory and disk on this computer. Scale 65 is about 100 GB in Postgres.
A database that already has one of these tables is left alone, unless --replace is given: that drops those tables
(only TPC-H's eight names) and loads them again. Afterwards the row counts are compared with the generated data.

Exit codes: 0 loaded and the counts match, 1 the counts differ, 2 anything else went wrong.
"""

import argparse
import functools
import getpass
import math
import os
import sys
import tempfile
import time
from collections.abc import Iterator
from itertools import chain
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import quote

import duckdb
import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from pg2lake.connection.duck import load_extension
from pg2lake.sources.mysql import source as mysql
from pg2lake.sources.postgres import source as postgres

PASSWORD_VARIABLE = "TPCH_PASSWORD"
CONNECT_SECONDS = 10
INCOMPLETE = "The load is incomplete. Run it again with --replace."
MONGO_BATCH = 10_000
PART_SCALE = 1                  # how much is generated at once, as a scale factor

# Table: (primary key, columns). The text lengths are those of the TPC-H specification; the other types are the ones
# DuckDB generates. The same text is valid in Postgres and MySQL. No column is ever NULL.
TABLES = {
    "region": ("r_regionkey", "r_regionkey integer, r_name varchar(25), r_comment varchar(152)"),
    "nation": ("n_nationkey", "n_nationkey integer, n_name varchar(25), n_regionkey integer, n_comment varchar(152)"),
    "supplier": ("s_suppkey", "s_suppkey bigint, s_name varchar(25), s_address varchar(40), s_nationkey integer, "
                 "s_phone varchar(15), s_acctbal decimal(15,2), s_comment varchar(101)"),
    "customer": ("c_custkey", "c_custkey bigint, c_name varchar(25), c_address varchar(40), c_nationkey integer, "
                 "c_phone varchar(15), c_acctbal decimal(15,2), c_mktsegment varchar(10), c_comment varchar(117)"),
    "part": ("p_partkey", "p_partkey bigint, p_name varchar(55), p_mfgr varchar(25), p_brand varchar(10), "
             "p_type varchar(25), p_size integer, p_container varchar(10), p_retailprice decimal(15,2), "
             "p_comment varchar(23)"),
    "partsupp": ("ps_partkey, ps_suppkey", "ps_partkey bigint, ps_suppkey bigint, ps_availqty bigint, "
                 "ps_supplycost decimal(15,2), ps_comment varchar(199)"),
    "orders": ("o_orderkey", "o_orderkey bigint, o_custkey bigint, o_orderstatus varchar(1), "
               "o_totalprice decimal(15,2), o_orderdate date, o_orderpriority varchar(15), o_clerk varchar(15), "
               "o_shippriority integer, o_comment varchar(79)"),
    "lineitem": ("l_orderkey, l_linenumber", "l_orderkey bigint, l_partkey bigint, l_suppkey bigint, "
                 "l_linenumber bigint, l_quantity decimal(15,2), l_extendedprice decimal(15,2), "
                 "l_discount decimal(15,2), l_tax decimal(15,2), l_returnflag varchar(1), l_linestatus varchar(1), "
                 "l_shipdate date, l_commitdate date, l_receiptdate date, l_shipinstruct varchar(25), "
                 "l_shipmode varchar(10), l_comment varchar(44)"),
}


class LoadError(Exception):
    """A problem to show the user as one line, without a traceback."""


def say(text: str) -> None:
    """Print at once, also when the output goes to a file."""
    print(text, flush=True)


def create_table(place: str, table: str, with_key: bool = True) -> str:
    """The CREATE TABLE statement, with `place` (already quoted) as the schema or database."""
    key, columns = TABLES[table]
    return f"CREATE TABLE {place}.{table} ({columns.replace(', ', ' NOT NULL, ')} NOT NULL{f', PRIMARY KEY ({key})' if with_key else ''})"


def copy_part(con, part: dict[str, str], place: str) -> None:
    """Insert one generated part into the attached database's tables."""
    for table, source in part.items():
        con.execute(f"INSERT INTO {place}.{table} SELECT * FROM {source}").fetchall()


class Postgres:
    """Loads through DuckDB, in one transaction: if anything fails, the database is as it was."""

    after_failure = "Nothing was changed: the load was rolled back."

    def __init__(self, a, password):
        """Work out the address, or use a.dsn, a complete one (load_tpch_cli.py). existing() is the first to connect."""
        if dsn := getattr(a, "dsn", ""):
            self.dsn = make_conninfo(**{"connect_timeout": CONNECT_SECONDS} | conninfo_to_dict(dsn))
        else:
            tls = {"sslmode": "require"} if a.tls else {}
            self.dsn = make_conninfo(host=a.host, port=a.port or 5432, user=a.user or "postgres", password=password or None,
                                     dbname=a.database or "postgres", connect_timeout=CONNECT_SECONDS, **tls)
        self.schema = a.schema or "public"
        self.place = '"' + self.schema.replace('"', '""') + '"'
        self.name = f"Postgres {postgres.describe(self.dsn, self.schema)}, schema {self.schema}"

    def redact(self, text: str) -> str:
        """An error message without the password."""
        return postgres.redact(text, self.dsn)

    def existing(self) -> list[str]:
        """The TPC-H names already taken in the schema, by a table or anything else."""
        with psycopg.connect(self.dsn) as conn:
            taken = {r[0] for r in conn.execute("SELECT relname FROM pg_class WHERE relnamespace = to_regnamespace(%s)",
                                                [self.place])}
        return [t for t in TABLES if t in taken]

    def load(self, con, parts, drop: list[str]) -> None:
        """Drop the tables in `drop`, then create and fill all eight. The keys come last: one index built at the end is
        much less work than one kept up to date for every row."""
        postgres.attach(con, SimpleNamespace(dsn=self.dsn), read_only=False)
        with psycopg.connect(self.dsn) as conn:
            missing = conn.execute("SELECT to_regnamespace(%s) IS NULL", [self.place]).fetchone()[0]
        statements = [f"CREATE SCHEMA {self.place}"] if missing else []
        if drop:
            statements.append("DROP TABLE " + ", ".join(f"{self.place}.{t}" for t in drop))
        statements += [create_table(self.place, t, with_key=False) for t in TABLES]
        con.execute("BEGIN")
        for statement in statements:
            con.execute("CALL postgres_execute('src', ?)", [statement]).fetchall()
        for part in parts:
            copy_part(con, part, f"src.{self.place}")
        say("Creating the primary keys...")
        for table, (key, _) in TABLES.items():
            con.execute("CALL postgres_execute('src', ?)", [f"ALTER TABLE {self.place}.{table} ADD PRIMARY KEY ({key})"]).fetchall()
        con.execute("COMMIT")
        self.after_failure = "All rows are loaded and the new tables stay, but their statistics and row counts weren't finished."
        with psycopg.connect(self.dsn, autocommit=True) as conn:        # so row estimates are right at once
            for table in TABLES:
                conn.execute(sql.SQL("ANALYZE {}").format(sql.Identifier(self.schema, table)))

    def count(self, table: str) -> int:
        """Rows in the table, counted by Postgres."""
        with psycopg.connect(self.dsn) as conn:
            return conn.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(self.schema, table))).fetchone()[0]


class MySQL:
    """Loads MySQL or MariaDB through DuckDB. MySQL can't undo CREATE and DROP, so a failure leaves a partial load."""

    after_failure = INCOMPLETE

    def __init__(self, a, password):
        """Work out the address, or use a.dsn, a complete one (load_tpch_cli.py). existing() is the first to connect."""
        if dsn := getattr(a, "dsn", ""):
            self.dsn = dsn if "connect_timeout=" in dsn else f"{dsn} connect_timeout={CONNECT_SECONDS}"
        else:
            host = f"[{a.host}]" if ":" in a.host else a.host
            options = f"connect_timeout={CONNECT_SECONDS}" + ("&ssl_mode=required" if a.tls else "")
            user = quote(a.user or "root", safe="")
            self.dsn = mysql.build_dsn(f"mysql://{user}@{host}:{a.port or mysql.DEFAULT_PORT}/?{options}", password)
        self.database = a.database or "tpch"
        self.place = "`" + self.database.replace("`", "``") + "`"
        self.name = f"{'MariaDB' if a.kind == 'mariadb' else 'MySQL'} {mysql.describe(self.dsn, self.database)}"
        self.con = duckdb.connect()
        if "`" in self.database:
            raise LoadError("DuckDB can't write to a MySQL database with a ` in its name")

    def attach(self, con) -> None:
        """Attach the server to a DuckDB connection as `src`."""
        mysql.attach(con, SimpleNamespace(dsn=self.dsn), read_only=False)

    def redact(self, text: str) -> str:
        """An error message without the password."""
        return mysql.redact(text, self.dsn)

    def ask(self, query: str) -> list:
        """The first column of a query that MySQL itself runs. MySQL returns some system names as bytes."""
        rows = self.con.execute("SELECT * FROM mysql_query('src', ?)", [query]).fetchall()
        return [r[0].decode() if isinstance(r[0], bytes) else r[0] for r in rows]

    def existing(self) -> list[str]:
        """The TPC-H names already taken in the database, by a table or view."""
        self.attach(self.con)
        name = self.database.replace("\\", "\\\\").replace("'", "''")
        taken = self.ask(f"SELECT table_name FROM information_schema.tables WHERE table_schema = '{name}'")
        return [t for t in TABLES if t in taken]

    def load(self, con, parts, drop: list[str]) -> None:
        """Drop the tables in `drop`, then create and fill all eight. The keys come first: MySQL stores the rows in key order."""
        self.attach(con)
        statements = []
        if self.database not in self.ask("SELECT schema_name FROM information_schema.schemata"):
            statements.append(f"CREATE DATABASE {self.place}")
        if drop:
            statements.append("DROP TABLE " + ", ".join(f"{self.place}.{t}" for t in drop))
        for statement in statements + [create_table(self.place, t) for t in TABLES]:
            con.execute("CALL mysql_execute('src', ?)", [statement]).fetchall()
        target = '"' + self.database.replace('"', '""') + '"'
        for part in parts:
            copy_part(con, part, f"src.{target}")
        for table in TABLES:            # so the table sizes MySQL reports are right at once
            self.ask(f"ANALYZE TABLE {self.place}.{table}")

    def count(self, table: str) -> int:
        """Rows in the table, counted by MySQL."""
        return self.ask(f"SELECT count(*) FROM {self.place}.{table}")[0]


class MongoDB:
    """One collection per table and one flat document per row, with a unique index on the table's key. Decimals are
    stored as Decimal128 and dates as midnight UTC. A failure leaves a partial load."""

    after_failure = INCOMPLETE

    def __init__(self, a, password):
        """Work out the address. The first connection is made by existing()."""
        try:
            import pymongo
        except ImportError:
            raise LoadError("MongoDB needs the pymongo package: uv run --extra mongodb python scripts/load_tpch.py ...") from None
        login = {"username": a.user, "password": password, "authSource": a.auth_source} if a.user else {}
        if a.tls:
            login["tls"] = True
        # A mongodb+srv:// address finds its own ports.
        port = {} if "://" in a.host else {"port": a.port or 27017}
        self.client = pymongo.MongoClient(a.host, **port, **login, serverSelectionTimeoutMS=CONNECT_SECONDS * 1000)
        self.db = self.client[a.database or "tpch"]
        self.name = f"MongoDB {a.host}{''.join(f':{p}' for p in port.values())}/{self.db.name}"

    def redact(self, text: str) -> str:
        """pymongo's messages don't hold the password, only a long description of the servers: keep the first part."""
        return text.split(", Timeout:")[0].split(", full error:")[0]

    def existing(self) -> list[str]:
        """The TPC-H names already taken by a collection."""
        taken = self.db.list_collection_names()
        return [t for t in TABLES if t in taken]

    def load(self, con, parts, drop: list[str]) -> None:
        """Drop the collections in `drop`, then create and fill all eight."""
        for table in drop:
            self.db.drop_collection(table)
        for table in TABLES:
            self.db.create_collection(table)
        for part in parts:
            for table, source in part.items():
                for documents in self.documents(con, source):
                    self.db[table].insert_many(documents, ordered=False)
        for table, (key, _) in TABLES.items():
            self.db[table].create_index([(k, 1) for k in key.split(", ")], unique=True)

    def documents(self, con, source: str):
        """The rows of one generated table of a part as batches of documents, in types MongoDB can store."""
        from bson.decimal128 import Decimal128

        decimal = functools.lru_cache(100_000)(Decimal128)      # slow to make, and most values repeat
        described = [(r[0], r[1]) for r in con.execute(f"DESCRIBE SELECT * FROM {source}").fetchall()]
        names = [name for name, _ in described]
        decimals = [name for name, kind in described if kind.startswith("DECIMAL")]
        columns = ", ".join(f"{name}::TIMESTAMP" if kind == "DATE" else name for name, kind in described)
        result = con.execute(f"SELECT {columns} FROM {source}")
        while rows := result.fetchmany(MONGO_BATCH):
            batch = [dict(zip(names, row)) for row in rows]
            for document in batch:
                for name in decimals:
                    document[name] = decimal(document[name])
            yield batch

    def count(self, table: str) -> int:
        """Documents in the collection, counted one by one, not estimated."""
        return self.db[table].count_documents({})


TARGETS = {"postgres": Postgres, "mysql": MySQL, "mariadb": MySQL, "mongodb": MongoDB}


def generate(folder: str, scale: float, expected: dict[str, int]) -> Iterator[dict[str, str]]:
    """The eight tables in parts of about PART_SCALE: for each part, where DuckDB reads each table from. A part's files are
    deleted when the next one is asked for. Together the parts are exactly what TPC-H generates at once.
    `expected` is filled with the number of rows generated so far."""
    parts = math.ceil(scale / PART_SCALE)
    for step in range(parts):
        began = time.monotonic()
        with tempfile.TemporaryDirectory(dir=folder) as here:
            part = generate_part(Path(here), scale, parts, step)
            with duckdb.connect() as con:
                rows = {t: con.execute(f"SELECT count(*) FROM {source}").fetchall()[0][0] for t, source in part.items()}
            for table, n in rows.items():
                expected[table] = expected.get(table, 0) + n
            yield part
        say(f"  part {step + 1} of {parts}: {sum(rows.values()):,} rows in {time.monotonic() - began:.1f} s")


def generate_part(folder: Path, scale: float, parts: int, step: int) -> dict[str, str]:
    """Write one part's tables as Parquet files into `folder`, and return how DuckDB reads each. Files, because a loading
    connection inside a transaction doesn't see tables that another one makes later."""
    with duckdb.connect(str(folder / "tpch.duckdb")) as con:
        load_extension(con, "tpch")
        con.execute(f"CALL dbgen(sf = {scale!r}" + (f", children = {parts}, step = {step}" if parts > 1 else "") + ")").fetchall()
        # With fewer than 240 suppliers, TPC-H's formula can give a part the same supplier twice.
        keys = TABLES["partsupp"][0]
        if scale < 0.1 and con.execute(f"SELECT 1 FROM main.partsupp GROUP BY {keys} HAVING count(*) > 1 LIMIT 1").fetchall():
            raise LoadError(f"TPC-H has duplicate partsupp keys at scale {scale:g}. Nothing was changed. "
                            "Use 0.01, or anything from 0.024 up.")
        files = {t: str(folder / f"{t}.parquet").replace("'", "''") for t in TABLES}
        for table, file in files.items():
            con.execute(f"COPY main.{table} TO '{file}' (FORMAT parquet)").fetchall()
    (folder / "tpch.duckdb").unlink()
    return {table: f"read_parquet('{file}')" for table, file in files.items()}


def differences(expected: dict[str, int], target) -> list[str]:
    """Print each table's row count in the target, and return the tables where it isn't the expected one."""
    wrong = []
    for table, rows in expected.items():
        found = target.count(table)
        say(f"  {table:<9} {found:>12,} rows  {'ok' if found == rows else f'MISMATCH: {rows:,} were generated'}")
        if found != rows:
            wrong.append(table)
    return wrong


def run(a, password: str) -> int:
    """Check the target, generate, load and compare. Returns the exit code."""
    target, loading = None, False
    try:
        target = TARGETS[a.kind](a, password)
        say(target.name)
        found = target.existing()
        if found and not a.replace:
            raise LoadError(f"Already there: {', '.join(found)}. Nothing was changed. --replace deletes and reloads them; "
                            f"or choose another {'--schema' if a.kind == 'postgres' else '--database'}.")
        expected: dict[str, int] = {}
        with tempfile.TemporaryDirectory(prefix="pg2lake-tpch-") as folder, duckdb.connect() as con:
            say(f"Generating and loading TPC-H at scale {a.scale:g}" + (f", replacing {', '.join(found)}..." if found else "..."))
            parts = generate(folder, a.scale, expected)
            first = next(parts)             # before the database is touched: generating it can fail
            loading = True
            target.load(con, chain([first], parts), found)
            loading = False                 # an unfinished transaction is rolled back when `con` closes
        say("Checking...")
        wrong = differences(expected, target)
    except (KeyboardInterrupt, Exception) as error:
        text = "Stopped." if isinstance(error, KeyboardInterrupt) else str(error).strip() or type(error).__name__
        if loading:
            text += f"\n{target.after_failure}"
        print(f"Error: {target.redact(text) if target else text}", file=sys.stderr)
        return 2
    if wrong:
        print(f"Error: the row counts of {', '.join(wrong)} differ from the generated data.", file=sys.stderr)
        return 1
    say("Done: all 8 tables have the generated number of rows.")
    return 0


def scale_factor(text: str) -> float:
    """A scale factor above 0."""
    value = float(text)
    if not (math.isfinite(value) and value > 0):
        raise argparse.ArgumentTypeError("must be above 0")
    return value


def parser() -> argparse.ArgumentParser:
    """The command line."""
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("kind", choices=TARGETS, help="type of database")
    p.add_argument("--host", required=True, help="server to load into; for MongoDB also mongodb+srv://name")
    p.add_argument("--port", type=int, help="default: 5432, 3306 or 27017")
    p.add_argument("--user", help="default: postgres, root, or no login for MongoDB")
    p.add_argument("-W", "--ask-password", action="store_true", help=f"ask for the password (default: ${PASSWORD_VARIABLE})")
    p.add_argument("--database", help="default: postgres (must exist) for Postgres, else tpch (created if needed)")
    p.add_argument("--schema", help="Postgres only, default: public (created if needed)")
    p.add_argument("--auth-source", default="admin", help="MongoDB only: database that holds the user (default: admin)")
    p.add_argument("--tls", action="store_true", help="refuse an unencrypted connection")
    p.add_argument("--scale", type=scale_factor, default=0.1, help="TPC-H scale factor (default: 0.1)")
    p.add_argument("--replace", action="store_true", help="drop TPC-H tables that already exist, and load them again")
    return p


def main(argv=None) -> int:
    """Check the options, get the password and run."""
    p = parser()
    a = p.parse_args(argv)
    if a.schema and a.kind != "postgres":
        p.error("--schema is for Postgres; use --database")
    if "@" in a.host:
        p.error(f"--host takes no login: use --user, and ${PASSWORD_VARIABLE} or -W")
    if "://" in a.host and a.kind != "mongodb":
        p.error("--host takes a host name, not a URL")
    password = getpass.getpass("Password: ") if a.ask_password else os.environ.get(PASSWORD_VARIABLE, "")
    if password and a.kind == "mongodb" and not a.user:
        p.error("a password for MongoDB needs --user")
    return run(a, password)


if __name__ == "__main__":
    sys.exit(main())
