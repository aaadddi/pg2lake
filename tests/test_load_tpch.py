"""scripts/load_tpch.py: its options, what it refuses, and real loads compared with the generated data value by value.

The real loads need disposable servers, and make and delete a schema or database of their own there:

    PG2LAKE_TEST_PG=postgresql://postgres:test@127.0.0.1:55432/postgres
    PG2LAKE_TEST_MYSQL="host=127.0.0.1 port=53306 user=root password=test"
    PG2LAKE_TEST_MONGODB=mongodb://root:test@127.0.0.1:57017        # and: uv sync --extra mongodb
"""

import importlib.util
import os
import sys
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import unquote, urlsplit

import psycopg
import psycopg.sql
import pytest
from psycopg.conninfo import conninfo_to_dict

from pg2lake.sources.mysql import source as mysql

_spec = importlib.util.spec_from_file_location("load_tpch", Path(__file__).parents[1] / "scripts" / "load_tpch.py")
load_tpch = importlib.util.module_from_spec(_spec)
sys.modules["load_tpch"] = load_tpch
_spec.loader.exec_module(load_tpch)

SCALE = 0.01
NAME = f"tpch_test_{os.getpid()}"


@pytest.fixture(scope="module")
def generated(tmp_path_factory):
    """A DuckDB connection with the data the script generates."""
    import duckdb

    with duckdb.connect() as con:
        load_tpch.load_extension(con, "tpch")
        con.execute(f"CALL dbgen(sf = {SCALE})").fetchall()
        yield con


@pytest.mark.parametrize("parts", [1, 3])
def test_parts_are_the_whole(generated, monkeypatch, tmp_path, parts):
    """However many parts there are, every row is there once, and each part's files are gone before the next is made."""
    monkeypatch.setattr(load_tpch, "PART_SCALE", SCALE / parts)
    expected, seen = {}, 0
    generated.execute("CREATE OR REPLACE TEMP TABLE found (name VARCHAR, hash HUGEINT)")
    for part in load_tpch.generate(str(tmp_path), SCALE, expected):
        seen += 1
        assert len(list(tmp_path.iterdir())) == 1
        for table, source in part.items():
            generated.execute(f"INSERT INTO found SELECT '{table}', hash(x) FROM {source} x")
    assert seen == parts and not list(tmp_path.iterdir())
    for table in load_tpch.TABLES:
        whole = generated.execute(f"SELECT count(*), sum(hash(x)::HUGEINT) FROM main.{table} x").fetchall()
        assert generated.execute("SELECT count(*), sum(hash) FROM found WHERE name = ?", [table]).fetchall() == whole, table
        assert expected[table] == whole[0][0]


def test_the_number_of_parts(monkeypatch, tmp_path):
    """Scale 1 and below is generated at once, 65 in 65 parts."""
    asked = []
    monkeypatch.setattr(load_tpch, "generate_part", lambda folder, scale, parts, step: asked.append((parts, step)) or {})
    for scale, parts in ((0.01, 1), (1, 1), (1.5, 2), (65, 65)):
        asked.clear()
        list(load_tpch.generate(str(tmp_path), scale, {}))
        assert asked == [(parts, step) for step in range(parts)]


def test_columns_are_the_generated_ones(generated):
    """INSERT ... SELECT * goes by position, so a swapped column would be filled with the wrong values."""
    for table, (key, columns) in load_tpch.TABLES.items():
        names = [c.split()[0] for c in columns.split(", ")]
        assert names == [r[0] for r in generated.execute(f"DESCRIBE main.{table}").fetchall()]
        assert set(key.split(", ")) <= set(names)


@pytest.mark.parametrize("options", [
    ["postgres"], ["oracle", "--host", "x"], ["postgres", "--host", "x", "--scale", "0"],
    ["postgres", "--host", "x", "--scale", "nan"], ["mysql", "--host", "x", "--schema", "s"],
    ["postgres", "--host", "postgresql://x/db"]])
def test_bad_options(options):
    """Refused before connecting anywhere."""
    with pytest.raises(SystemExit) as stop:
        load_tpch.main(options)
    assert stop.value.code == 2


def test_a_login_in_the_host_is_refused_without_repeating_it(capsys):
    """The host is printed, so it must not hold a password."""
    with pytest.raises(SystemExit):
        load_tpch.main(["mongodb", "--host", "mongodb+srv://me:hunter22@example.com"])
    assert "hunter22" not in capsys.readouterr().err


class FakeTarget:
    """A database that already has `found` and ends up with one lineitem row too few."""

    name, after_failure, found, loaded = "fake", load_tpch.INCOMPLETE, [], False

    def __init__(self, a, password):
        """Nothing to connect to."""

    def existing(self):
        """The tables already there."""
        return self.found

    def redact(self, text):
        """Nothing to hide."""
        return text

    def load(self, con, parts, drop):
        """Note that it was called, and what was generated."""
        type(self).loaded = True
        self.rows = {t: con.execute(f"SELECT count(*) FROM {source}").fetchall()[0][0] for part in parts for t, source in part.items()}

    def count(self, table):
        """One row is missing from lineitem."""
        return self.rows[table] - (table == "lineitem")


def test_a_missing_row_exits_1(monkeypatch, capsys):
    """The check after loading can fail."""
    monkeypatch.setitem(load_tpch.TARGETS, "postgres", type("Fake", (FakeTarget,), {}))
    assert load_tpch.main(["postgres", "--host", "x", "--scale", str(SCALE)]) == 1
    assert "lineitem differ" in capsys.readouterr().err


def test_existing_tables_stop_it(monkeypatch, capsys):
    """Nothing is loaded without --replace."""
    fake = type("Fake", (FakeTarget,), {"found": ["orders"]})
    monkeypatch.setitem(load_tpch.TARGETS, "postgres", fake)
    assert load_tpch.main(["postgres", "--host", "x"]) == 2
    assert not fake.loaded and "Already there: orders" in capsys.readouterr().err


def test_a_scale_with_duplicate_keys_is_refused_before_loading(monkeypatch, capsys):
    """TPC-H's formula for suppliers repeats itself at some very small scales."""
    fake = type("Fake", (FakeTarget,), {})
    monkeypatch.setitem(load_tpch.TARGETS, "postgres", fake)
    assert load_tpch.main(["postgres", "--host", "x", "--scale", "0.012"]) == 2
    assert not fake.loaded and "duplicate partsupp keys" in capsys.readouterr().err


def load(monkeypatch, kind, address, *options) -> int:
    """Run the script against a test server."""
    monkeypatch.setenv(load_tpch.PASSWORD_VARIABLE, address.get("password") or "")
    login = ["--user", address["user"]] if address.get("user") else []
    return load_tpch.main([kind, "--host", address["host"], "--port", str(address["port"]), *login,
                           "--scale", str(SCALE), *options])


def check(monkeypatch, capsys, generated, kind, address, options, damage, read) -> None:
    """Load, compare every value, refuse to load again, then repair a damaged table with --replace."""
    def same():
        """Every row of every table equals the generated one."""
        for table, (key, _) in load_tpch.TABLES.items():
            assert read(table, key) == generated.execute(f"SELECT * FROM main.{table} ORDER BY {key}").fetchall(), table

    with monkeypatch.context() as patched:
        patched.setattr(load_tpch, "PART_SCALE", SCALE / 3)
        assert load(monkeypatch, kind, address, *options) == 0
    assert "part 3 of 3" in capsys.readouterr().out
    same()
    damage()
    assert load(monkeypatch, kind, address, *options) == 2
    assert "Already there" in capsys.readouterr().err
    assert len(read("region", "r_regionkey")) == 4          # still damaged: nothing was touched
    assert load(monkeypatch, kind, address, *options, "--replace") == 0
    same()
    if address.get("password"):
        assert load(monkeypatch, kind, address | {"password": "wrong-secret"}, *options) == 2
        shown = capsys.readouterr()
        assert "wrong-secret" not in shown.err + shown.out


@pytest.mark.skipif(not os.environ.get("PG2LAKE_TEST_PG"), reason="set PG2LAKE_TEST_PG to a disposable Postgres")
def test_postgres(monkeypatch, capsys, generated):
    """Also: a table that something depends on can't be replaced, and then all the old tables are still there."""
    dsn = os.environ["PG2LAKE_TEST_PG"]
    address = {"port": 5432} | conninfo_to_dict(dsn)
    options = ["--database", address.get("dbname", "postgres"), "--schema", NAME]
    with psycopg.connect(dsn, autocommit=True) as conn:
        def read(table, key):
            """The table's rows in key order."""
            return conn.execute(f"SELECT * FROM {NAME}.{table} ORDER BY {key}").fetchall()

        try:
            check(monkeypatch, capsys, generated, "postgres", address, options,
                  lambda: conn.execute(f"DELETE FROM {NAME}.region WHERE r_regionkey = 0"), read)
            conn.execute(f"CREATE VIEW {NAME}.v AS SELECT * FROM {NAME}.lineitem")
            assert load(monkeypatch, "postgres", address, *options, "--replace") == 2
            assert "rolled back" in capsys.readouterr().err and len(read("region", "r_regionkey")) == 5
            conn.execute(f"DROP VIEW {NAME}.v")
            make = load_tpch.generate_part

            def second_fails(folder, scale, parts, step):
                """The first part is made, the next isn't."""
                if step:
                    raise OSError("disk full")
                return make(folder, scale, parts, step)

            with monkeypatch.context() as patched:      # the second of three parts fails
                patched.setattr(load_tpch, "PART_SCALE", SCALE / 3)
                patched.setattr(load_tpch, "generate_part", second_fails)
                assert load(monkeypatch, "postgres", address, *options, "--replace") == 2
            assert "disk full" in (shown := capsys.readouterr().err) and "rolled back" in shown
            assert read("orders", "o_orderkey") == generated.execute("SELECT * FROM main.orders ORDER BY 1").fetchall()
            keys = conn.execute("SELECT count(*) FROM pg_index WHERE indisprimary AND indrelid::regclass::text LIKE %s", [f"{NAME}.%"])
            assert keys.fetchone()[0] == 8

            def no_analyze(text):
                """Fails for ANALYZE, which runs after the load is committed."""
                if text.startswith("ANALYZE"):
                    raise OSError("connection lost")
                return psycopg.sql.SQL(text)

            conn.execute(f"DELETE FROM {NAME}.region WHERE r_regionkey = 0")
            with monkeypatch.context() as patched:
                patched.setattr(load_tpch, "sql", SimpleNamespace(SQL=no_analyze, Identifier=psycopg.sql.Identifier))
                assert load(monkeypatch, "postgres", address, *options, "--replace") == 2
            shown = capsys.readouterr().err
            assert "the new tables stay" in shown and "rolled back" not in shown and len(read("region", "r_regionkey")) == 5
        finally:
            conn.execute(f"DROP SCHEMA IF EXISTS {NAME} CASCADE")


@pytest.mark.skipif(not os.environ.get("PG2LAKE_TEST_MYSQL"), reason="set PG2LAKE_TEST_MYSQL to a disposable MySQL")
def test_mysql(monkeypatch, capsys, generated):
    """MySQL or MariaDB, whichever the address points at."""
    import duckdb

    dsn = mysql.build_dsn(os.environ["PG2LAKE_TEST_MYSQL"])
    con = duckdb.connect()
    mysql.attach(con, SimpleNamespace(dsn=dsn), read_only=False)

    def execute(statement):
        """Run a statement in MySQL."""
        con.execute("CALL mysql_execute('src', ?)", [statement]).fetchall()

    def read(table, key):
        """The table's rows in key order."""
        return con.execute(f"SELECT * FROM src.{NAME}.{table} ORDER BY {key}").fetchall()

    try:
        check(monkeypatch, capsys, generated, "mysql", mysql._parse(dsn), ["--database", NAME],
              lambda: execute(f"DELETE FROM {NAME}.region WHERE r_regionkey = 0"), read)
    finally:
        execute(f"DROP DATABASE IF EXISTS {NAME}")
        con.close()


@pytest.mark.skipif(not os.environ.get("PG2LAKE_TEST_MONGODB"), reason="set PG2LAKE_TEST_MONGODB to a disposable MongoDB")
def test_mongodb(monkeypatch, capsys, generated):
    """Decimals and dates come back as the generated values."""
    pymongo = pytest.importorskip("pymongo")
    from bson.decimal128 import Decimal128

    url = os.environ["PG2LAKE_TEST_MONGODB"]
    parts = urlsplit(url)
    address = {"host": parts.hostname, "port": parts.port or 27017, "user": unquote(parts.username or ""),
               "password": unquote(parts.password or "")}

    def plain(value):
        """A stored value as DuckDB returns it."""
        return value.to_decimal() if isinstance(value, Decimal128) else value.date() if hasattr(value, "date") else value

    with pymongo.MongoClient(url) as client:
        def read(table, key):
            """The collection's documents as rows in key order, without MongoDB's own _id."""
            found = client[NAME][table].find({}, {"_id": 0}).sort([(k, 1) for k in key.split(", ")])
            return [tuple(plain(v) for v in document.values()) for document in found]

        try:
            check(monkeypatch, capsys, generated, "mongodb", address, ["--database", NAME],
                  lambda: client[NAME].region.delete_one({"r_regionkey": 0}), read)
            assert "l_orderkey_1_l_linenumber_1" in client[NAME].lineitem.index_information()
        finally:
            client.drop_database(NAME)
