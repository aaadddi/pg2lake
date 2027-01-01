"""Testing a connection before it is saved (sources/connection_check.py), and the button for it in New connection.

The tests with a server need the ones of test_cdc_postgres.py and test_mysql_setup.py. Each has a user with exactly the rights it names.
"""

import os
import socket
import threading
import time
import uuid
from contextlib import contextmanager

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from pg2lake import sources
from pg2lake.connection import connections
from pg2lake.connection.config import make_settings
from pg2lake.sources import logs
from pg2lake.sources.changes import GROUPS, LOGIN, NETWORK, REPLICATION, SERVER, TABLES
from pg2lake.sources.connection_check import check_connection

from test_app_home import app, click, folder  # noqa: F401

PG, MYSQL = os.environ.get("PG2LAKE_TEST_CDC_PG"), os.environ.get("PG2LAKE_TEST_MYSQL")
needs_postgres = pytest.mark.skipif(not PG, reason="set PG2LAKE_TEST_CDC_PG to a disposable Postgres with wal_level=logical")
needs_mysql = pytest.mark.skipif(not MYSQL, reason="set PG2LAKE_TEST_MYSQL to a disposable MySQL")
PW = "few-rights-1"


def states(report):
    """{group: True, False, or None if it wasn't checked}, without the single tables."""
    return {g: None if any(c.skipped for c in report.of(g)) else all(c.ok for c in report.of(g)) for g in GROUPS}


# ---------------------------------------------------------------- without a server

@pytest.mark.parametrize("url", ["postgresql://me@127.0.0.1:1/x", "mysql://me@127.0.0.1:1/x"])
def test_nothing_listens(url):
    """It is the network, and the rest isn't checked."""
    if url.startswith("mysql"):
        pytest.importorskip("pymysql")
    report = check_connection(make_settings(url, PW, "x", kind=url.split("://")[0].replace("postgresql", "postgres")))
    assert states(report) == {NETWORK: False, LOGIN: None, SERVER: None, TABLES: None, REPLICATION: None}
    assert "nothing listens there" in report.of(NETWORK)[0].detail and not report.can_copy


def test_without_the_package_for_replication(monkeypatch):
    """Copying needs no extra package, so the rest is still tested."""
    def missing(settings):
        """The package isn't there."""
        raise ImportError("needs the package pymysql: pip install 'pg2lake[mysql]'")

    monkeypatch.setattr(logs, "of", missing)
    monkeypatch.setattr("pg2lake.sources.list_tables", lambda settings: ["a", "b"])
    monkeypatch.setattr("pg2lake.sources.mysql.source.unreadable", lambda settings, tables: [])
    report = check_connection(make_settings("mysql://me@db/x", PW, "x", kind="mysql"))
    assert report.can_copy and not report.can_replicate and report.tables == 2
    assert "pip install" in report.of(REPLICATION)[0].detail


def test_a_server_that_accepts_and_then_says_nothing(monkeypatch):
    """MySQL speaks first. A server that doesn't must not hold up the page for ever."""
    pytest.importorskip("pymysql")
    from pg2lake.sources import connection_check

    monkeypatch.setattr(connection_check, "SILENCE_S", 1)
    with socket.create_server(("127.0.0.1", 0)) as silent:
        began = time.monotonic()
        report = check_connection(make_settings(f"mysql://me@127.0.0.1:{silent.getsockname()[1]}/x", PW, "x", kind="mysql"))
    assert time.monotonic() - began < 10 and not report.can_copy


@pytest.mark.parametrize("url, limit", [
    ("postgresql://me@db/x", "7"), ("postgresql://me:connect_timeout@db/x", "7"), ("postgresql://me@db/x?connect_timeout=3", "3")])
def test_the_time_limit_for_connecting(url, limit):
    """Only an option counts as one, not a password with that text."""
    from pg2lake.sources.postgres.source import impatient

    assert conninfo_to_dict(impatient(make_settings(url, None, "public"), 7).dsn)["connect_timeout"] == limit


@contextmanager
def silent_postgres():
    """The address of a server that says nothing after the login."""
    def serve():
        """Let one client in, and never answer its first query."""
        client = server.accept()[0]
        while int.from_bytes(client.recv(1024)[4:8], "big") != 3 << 16:          # it asks for encryption first
            client.sendall(b"N")
        client.sendall(b"R\0\0\0\x08\0\0\0\0" + b"Z\0\0\0\x05I")                  # signed in, ready
        while client.recv(1024):
            pass
        client.close()

    with socket.create_server(("127.0.0.1", 0)) as server:
        threading.Thread(target=serve, daemon=True).start()
        yield f"postgresql://me@127.0.0.1:{server.getsockname()[1]}/x"


def test_postgres_that_says_nothing_after_the_login(monkeypatch):
    """libpq's own time limit ends with the login."""
    from pg2lake.sources import connection_check

    monkeypatch.setattr(connection_check, "SILENCE_S", 1)
    with silent_postgres() as url:
        began = time.monotonic()
        report = check_connection(make_settings(url, PW, "public"))
    assert time.monotonic() - began < 10 and not report.can_copy
    assert "the server said nothing for 1 s" in report.of(LOGIN)[0].detail


@needs_postgres
def test_a_slow_answer_is_not_silence_without_a_limit(postgres):
    """Only a limit that was asked for ends a statement, and answers in time are left alone."""
    from pg2lake.sources.postgres import replication

    settings = postgres[1]
    with replication.connect(settings) as conn:
        assert conn.execute("SELECT 1 FROM pg_sleep(1.5)").fetchone() == (1,)
    with replication.connect(settings, 1) as conn:
        assert conn.execute("SELECT count(*) FROM generate_series(1, 1000)").fetchone() == (1000,)
        with pytest.raises(psycopg.OperationalError, match="said nothing for 1 s"):
            conn.execute("SELECT pg_sleep(5)")


def test_an_account_with_a_quote_in_its_name(monkeypatch):
    """Every GRANT for it must be valid."""
    pymysql = pytest.importorskip("pymysql")
    from pg2lake.sources.mysql import hidden, replication
    from test_mysql_setup import FakeConnection

    def not_allowed(conn):
        """This login may not read the statistics."""
        raise pymysql.err.OperationalError(1142, "SELECT command denied")

    assert replication._account(FakeConnection(("SELECT CURRENT_USER()", [("o'br\\ien@%",)]))) == r"'o''br\\ien'@'%'"
    conn = FakeConnection(("SELECT CURRENT_USER()", [("o'brien@%",)]), ("SHOW GRANTS", []), ("SELECT @@performance_schema", [(1,)]))
    monkeypatch.setattr(hidden, "open_sessions", not_allowed)
    assert "TO 'o''brien'@'%';" in hidden.check(conn).warning
    assert [c.sql for c in replication._check_rights(conn, "a`b", {})][-1] == "GRANT LOCK TABLES ON `a``b`.* TO 'o''brien'@'%';"


# The address of Amazon RDS with an internet gateway has several computers behind it, and libpq tries all of them.
REFUSED = "connection to server at \"db.example.com\" ({}), port 5432 failed: FATAL:  {}"


@pytest.mark.parametrize("said, shown", [
    ('PAM authentication failed for user "me"', "older than 15 minutes"),
    ('password authentication failed for user "me"', 'FATAL:  password authentication failed for user "me"')])
def test_a_refused_login_is_told_once(monkeypatch, said, shown):
    """Not once for every address. Amazon says "PAM" if a token is wrong or has expired."""
    from pg2lake.sources.postgres import checks

    monkeypatch.setattr(checks, "why_unreachable", lambda *_: "")
    error = psycopg.OperationalError("connection failed: " + "\n".join(REFUSED.format(ip, said) for ip in ("10.0.0.1", "10.0.0.2")))
    found = checks.connection_failed(make_settings("postgresql://me@db.example.com/x", PW, "public"), error)
    login = next(c.detail for c in found if c.group == LOGIN)
    assert shown in login and login.count("authentication failed") == 1 and "10.0.0" not in login


# ---------------------------------------------------------------- Postgres

@pytest.fixture
def postgres():
    """(run as administrator, settings of a user without rights, its name) and a schema with two tables."""
    name = f"conn_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(PG, autocommit=True) as con:
        con.execute(f"CREATE SCHEMA {name}; CREATE TABLE {name}.a (id int PRIMARY KEY); CREATE TABLE {name}.b (v text);"
                    f"CREATE ROLE {name} LOGIN PASSWORD '{PW}'")
        try:
            yield con.execute, make_settings(make_conninfo(PG, user=name, password=PW), None, name), name
        finally:
            con.execute(f"DROP PUBLICATION IF EXISTS {name}")
            con.execute(f"DROP SCHEMA {name} CASCADE; DROP OWNED BY {name}; DROP ROLE {name}")


@needs_postgres
def test_postgres_as_administrator(postgres):
    """Everything is there, and a wrong password is told apart from the network."""
    _, _, name = postgres
    report = check_connection(make_settings(PG, None, name))
    assert set(states(report).values()) == {True} and not report.empty and report.can_replicate and (report.tables, report.sql) == (2, [])
    wrong = check_connection(make_settings(make_conninfo(PG, password="not-this-one"), None, name))
    assert states(wrong) == {NETWORK: True, LOGIN: False, SERVER: None, TABLES: None, REPLICATION: None}


@needs_postgres
def test_postgres_step_by_step(postgres):
    """No rights, then those for copying, then the SQL that is shown adds the rest. The test itself changes nothing."""
    run, settings, name = postgres
    nothing = check_connection(settings)
    assert states(nothing)[TABLES] is False and not nothing.can_copy and nothing.tables == 2
    assert {sql.split(" ON ")[0] for sql in nothing.sql} >= {"GRANT USAGE", "GRANT SELECT"}
    run(f"GRANT USAGE ON SCHEMA {name} TO {name}; GRANT SELECT ON {name}.a TO {name}")
    part = check_connection(settings)                          # the other table may be left out on purpose, but it is named
    assert part.can_copy and part.tables == 1 and part.unreadable == ["b"]
    run(f"GRANT SELECT ON {name}.b TO {name}")
    copying = check_connection(settings)
    assert states(copying) == {NETWORK: True, LOGIN: True, SERVER: True, TABLES: True, REPLICATION: False}
    assert copying.can_copy and not copying.can_replicate and copying.sql
    assert not run("SELECT 1 FROM pg_publication_tables WHERE schemaname = %s", (name,)).fetchall()
    publication = next(line for line in copying.sql if "CREATE PUBLICATION" in line).split()[2]
    try:
        run("\n".join(copying.sql))
        ready = check_connection(settings)
        assert ready.can_replicate and ready.refused == {} and ready.publication == publication.strip('"') and ready.sql == []
    finally:
        run(f"DROP PUBLICATION IF EXISTS {publication}")


@needs_postgres
def test_a_publication_without_the_tables_that_cant_be_replicated(postgres):
    """It has all it needs, so nothing is missing for the others."""
    run, settings, name = postgres
    run(f"CREATE UNLOGGED TABLE {name}.c (id int PRIMARY KEY); GRANT USAGE ON SCHEMA {name} TO {name}; "
        f"GRANT SELECT ON {name}.a, {name}.c TO {name}; ALTER ROLE {name} REPLICATION; CREATE PUBLICATION {name} FOR TABLE {name}.a")
    found = check_connection(settings)
    assert found.can_replicate and found.publication == name and list(found.refused) == ["c"] and found.sql == []


@needs_postgres
def test_row_level_security(postgres):
    """Postgres leaves out rows without an error, so a copy would miss them."""
    run, settings, name = postgres
    run(f"GRANT USAGE ON SCHEMA {name} TO {name}; GRANT SELECT ON ALL TABLES IN SCHEMA {name} TO {name};"
        f"ALTER TABLE {name}.a ENABLE ROW LEVEL SECURITY")
    found = check_connection(settings)
    detail = found.of(TABLES)[0].detail
    assert not found.can_copy and "row-level security can hide rows of a," in detail
    run(detail.split("with ")[-1])
    assert check_connection(settings).can_copy


@needs_postgres
def test_a_schema_without_tables(postgres, monkeypatch):
    """The schemas that have some are named, as after a typing mistake. The server is checked all the same."""
    _, _, name = postgres
    monkeypatch.setattr(sources, "list_schemas", lambda settings: pytest.fail("asked on a connection without a time limit"))
    found = check_connection(make_settings(PG, None, "no_such_schema"))
    assert states(found) == {NETWORK: True, LOGIN: True, SERVER: True, TABLES: False, REPLICATION: True}
    assert name in found.of(TABLES)[0].detail and found.empty and not found.can_copy and not found.can_replicate


@needs_postgres
def test_the_button_with_an_empty_database(folder):  # noqa: F811
    """As after creating one: nothing is wrong, and it says whether replication will work."""
    name, parts = f"empty_{uuid.uuid4().hex[:10]}", conninfo_to_dict(PG)
    with psycopg.connect(PG, autocommit=True) as con:
        con.execute(f"CREATE DATABASE {name}")
        try:
            at = click(click(app(), "New connection"), "type_Postgres")
            test_connection(at, URL=f"postgresql://{parts['user']}@{parts['host']}:{parts['port']}/{name}", Password=parts["password"])
            found = lines(at)
            assert ["green" in f for f in found] == [True, True, True, False, True]
            assert "orange" in found[3] and found[3].endswith("there are no tables in public") and "ready for it" in found[4]
            assert "no tables to copy yet" in at.info[0].value and not at.error and not at.code
        finally:
            con.execute(f"DROP DATABASE {name} WITH (FORCE)")


@needs_postgres
@pytest.mark.parametrize("on_rds", [True, False])
def test_settings_that_sql_cannot_change(postgres, monkeypatch, on_rds):
    """Amazon RDS refuses ALTER SYSTEM: there, a parameter group is the way, and no SQL is shown for it."""
    from dataclasses import replace

    from pg2lake.sources.postgres import checks

    look = checks._look
    monkeypatch.setattr(checks, "_look", lambda *a: replace(look(*a), on_rds=on_rds, wal_level="replica", slots_used=9, slots=9))
    found = check_connection(make_settings(PG, None, postgres[2]))
    log, slots = (next(c.detail for c in found.of(REPLICATION) if c.name == name) for name in ("wal_level", "replication slots"))
    assert found.can_copy and not found.can_replicate
    assert ("rds.logical_replication to 1" in log) == on_rds and ("parameter group" in slots) == on_rds
    assert [sql.split(" = ")[0] for sql in found.sql] == ([] if on_rds else ["ALTER SYSTEM SET wal_level",
                                                                            "ALTER SYSTEM SET max_replication_slots"])


# ---------------------------------------------------------------- MySQL

@pytest.fixture
def mysql():
    """The same for MySQL."""
    pymysql = pytest.importorskip("pymysql")
    from pg2lake.sources.mysql import source

    login, name = source._parse(MYSQL), f"conn_{uuid.uuid4().hex[:10]}"
    con = pymysql.connect(host=login["host"], port=int(login["port"]), user=login["user"], password=login["password"], autocommit=True)
    with con.cursor() as cursor:
        cursor.execute("SELECT @@GLOBAL.binlog_row_metadata")
        before = cursor.fetchone()[0]
        cursor.execute("SET GLOBAL binlog_row_metadata = 'FULL'")
        for sql in (f"CREATE DATABASE {name}", f"CREATE TABLE {name}.a (id INT PRIMARY KEY)", f"CREATE TABLE {name}.b (v INT)",
                    f"CREATE USER {name} IDENTIFIED BY '{PW}'"):
            cursor.execute(sql)
        try:
            yield cursor.execute, make_settings(f"mysql://{name}@{login['host']}:{login['port']}/", PW, name, kind="mysql"), name
        finally:
            cursor.execute(f"DROP DATABASE {name}")
            cursor.execute(f"DROP USER {name}")
            cursor.execute("SET GLOBAL binlog_row_metadata = %s", [before])
    con.close()


@needs_mysql
def test_mysql_step_by_step(mysql):
    """No rights, part of the tables, those for copying, then the SQL that is shown adds the rest."""
    run, settings, name = mysql
    nothing = check_connection(settings)
    assert states(nothing) == {NETWORK: True, LOGIN: True, SERVER: True, TABLES: False, REPLICATION: False} and nothing.tables == 0
    assert nothing.empty and "or none that this user may see" in nothing.of(TABLES)[0].detail
    run(f"GRANT SELECT ON {name}.a TO {name}")
    run(f"GRANT INSERT ON {name}.b TO {name}")                       # makes the table visible, but not its rows
    part = check_connection(settings)
    assert part.can_copy and part.tables == 1 and part.unreadable == ["b"]
    with logs.of(settings).connect(settings) as conn:
        assert logs.of(settings).schemas(conn) == [name] == sources.list_schemas(settings)
    run(f"GRANT SELECT (v) ON {name}.b TO {name}")
    run(f"ALTER TABLE {name}.b ADD COLUMN secret INT")               # one column isn't enough for a copy
    assert check_connection(settings).unreadable == ["b"]
    run(f"REVOKE SELECT ON {name}.a FROM {name}")
    run(f"GRANT INSERT ON {name}.a TO {name}")
    none = check_connection(settings)
    assert not none.can_copy and none.of(TABLES)[0].detail == "can't read a, b"
    for sql in next(sql for sql in none.sql if "SELECT" in sql).splitlines():
        run(sql)
    copying = check_connection(settings)
    assert states(copying) == {NETWORK: True, LOGIN: True, SERVER: True, TABLES: True, REPLICATION: False}
    assert copying.can_copy and not copying.can_replicate and len(copying.sql) == 3
    for sql in copying.sql:
        run(sql)
    ready = check_connection(settings)
    assert ready.can_replicate and ready.sql == [] and ready.refused == {}


@needs_mysql
def test_mysql_reading_without_the_package_for_replication(mysql, monkeypatch):
    """A table that is listed because of another right isn't ready to be copied."""
    def missing(settings):
        """The package isn't there."""
        raise ImportError("needs the package pymysql")

    run, settings, name = mysql
    monkeypatch.setattr(logs, "of", missing)
    run(f"GRANT INSERT ON {name}.* TO {name}")
    run(f"ALTER TABLE {name}.b ADD COLUMN secret INT")
    run(f"GRANT SELECT (v) ON {name}.b TO {name}")
    none = check_connection(settings)
    assert not none.can_copy and none.of(TABLES)[0].detail == "can't read a, b" and not none.empty
    run(f"GRANT SELECT ON {name}.a TO {name}")
    part = check_connection(settings)
    assert part.can_copy and part.tables == 1 and part.unreadable == ["b"]


@needs_mysql
def test_mysql_with_a_wrong_password(mysql):
    """The network works. The checks of `cdc check` say the same."""
    from pg2lake.cdc import CDC

    _, settings, name = mysql
    wrong = make_settings(settings.dsn, "not-this-one", name, kind="mysql")
    found = check_connection(wrong)
    assert states(found) == {NETWORK: True, LOGIN: False, SERVER: None, TABLES: None, REPLICATION: None}
    assert "Access denied" in found.of(LOGIN)[0].detail and "not-this-one" not in str(found)
    assert [c.ok for c in CDC(wrong).check(["a"])] == [c.ok for c in found.checks]


def test_mariadb_can_be_copied(monkeypatch):
    """It can't be replicated yet, which is no reason to say that nothing works."""
    pytest.importorskip("pymysql")
    from pg2lake.sources.mysql import replication
    from test_mysql_setup import FakeConnection

    conn = FakeConnection(("SHOW GLOBAL VARIABLES", [("version", "11.8.1-MariaDB")]), ("SELECT USER()", [("me@%",)]),
                          ("SELECT CURRENT_USER()", [("me@%",)]))
    conn.unix_socket, conn.host, conn.port = None, "db", 3306
    found = replication.check(conn, "shop", ["a"])
    assert [(c.group, c.ok) for c in found] == [(NETWORK, True), (LOGIN, True), (SERVER, True), (TABLES, True), (REPLICATION, False)]
    assert found[2].detail == "MariaDB 11.8.1-MariaDB"


# ---------------------------------------------------------------- the button

def test_connection(at, **values):
    """Fill in the form and press Test connection."""
    for label, value in values.items():
        next(t for t in at.text_input if t.label.startswith(label)).input(value)
    return click(at, "Test connection")


test_connection.__test__ = False


def lines(at):
    """The result's lines, without the characters that Markdown needs."""
    return [m.value.replace("\\", "") for m in at.markdown if ":material/" in m.value]


def test_the_button_without_a_server(folder):  # noqa: F811
    """A missing address, and one where nothing listens. Nothing is saved, and the password is never shown."""
    at = click(click(app(), "New connection"), "type_Postgres")
    test_connection(at)
    assert at.error[0].value.startswith("Enter a URL")
    test_connection(at, URL="postgresql://me@127.0.0.1:1/x", Password=PW)
    found = lines(at)
    assert len(found) == 5 and "nothing listens there" in found[0] and "red" in found[0] and all("not checked" in f for f in found[1:])
    assert "can't be used yet" in at.error[0].value and connections.load() == [] and not (folder / "pg2lake-data").exists()
    assert not any(PW in str(e.value) for e in (*at.markdown, *at.error, *at.caption))


@needs_postgres
def test_the_button_with_postgres(folder, postgres):  # noqa: F811
    """Missing replication only warns: the SQL is there, and Connect still works."""
    run, settings, name = postgres
    run(f"GRANT USAGE ON SCHEMA {name} TO {name}; GRANT SELECT ON ALL TABLES IN SCHEMA {name} TO {name}")
    parts = conninfo_to_dict(PG)
    at = click(click(app(), "New connection"), "type_Postgres")
    test_connection(at, URL=f"postgresql://{name}@{parts['host']}:{parts['port']}/{parts['dbname']}", Password=PW, Schema=name)
    found = lines(at)
    assert ["green" in f for f in found] == [True, True, True, True, False] and "orange" in found[4] and "2 tables can be read" in found[3]
    assert "once" in at.warning[0].value and f"ALTER ROLE \"{name}\" REPLICATION;" in at.code[0].value
    assert "--publication" not in " ".join(found) and connections.load() == []
    click(at, "Connect")
    assert at.success[0].value.startswith("Connected to") and len(connections.load()) == 1


@needs_mysql
def test_the_button_with_mysql(folder, mysql):  # noqa: F811
    """The same popup, with the commands of MySQL."""
    run, settings, name = mysql
    run(f"GRANT SELECT ON {name}.* TO {name}")
    parts = dict(p.split("=", 1) for p in settings.dsn.split())
    at = click(click(app(), "New connection"), "type_MySQL")
    test_connection(at, URL=f"mysql://{name}@{parts['host']}:{parts['port']}/{name}", Password=PW)
    found = lines(at)
    assert ["green" in f for f in found] == [True, True, True, True, False]
    assert "- LOCK TABLES: " in found[4] and "GRANT REPLICATION SLAVE ON *.*" in at.code[0].value and PW not in str([c.value for c in at.code])
    for command in at.code[0].value.splitlines():
        run(command)
    click(at, "Test connection")
    assert "Ready to copy tables and to replicate" in at.success[0].value and not at.code
