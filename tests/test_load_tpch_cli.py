"""scripts/load_tpch_cli.py: its questions, with typed answers, and what it does without a terminal.

The real loads need the servers of test_load_tpch.py, and make and delete a schema or database of their own there.
"""

import os
import sys
from pathlib import Path
from types import SimpleNamespace

import duckdb
import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

from pg2lake.connection import config, connections

SCRIPTS = str(Path(__file__).parents[1] / "scripts")
sys.path.insert(0, SCRIPTS)
import load_tpch_cli as script  # noqa: E402

sys.path.remove(SCRIPTS)
load_tpch, test_database = script.load_tpch, script.test_database

NAME = f"tpch_cli_test_{os.getpid()}"
SECRET = "s3cret-word"


@pytest.fixture(autouse=True)
def clean(monkeypatch, tmp_path):
    """No settings, saved connections or password of whoever runs the tests."""
    for name in ("PG2LAKE_PG_DSN", "PG2LAKE_KIND", "PG2LAKE_PG_SCHEMA", load_tpch.PASSWORD_VARIABLE):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(config, "_START_DIR", str(tmp_path))
    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: False))


@pytest.fixture
def type_in(monkeypatch):
    """type_in(answers, passwords): a terminal where these are typed. Returns the lists, which must end up empty."""
    def start(answers, passwords=()):
        answers, passwords = list(answers), list(passwords)
        monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: True))
        monkeypatch.setattr("builtins.input", lambda question: answers.pop(0))
        monkeypatch.setattr(script.getpass, "getpass", lambda question: passwords.pop(0))
        return answers, passwords
    return start


@pytest.fixture
def server(monkeypatch):
    """A fake server. `taken` maps a schema or database to the tables in it; `loads` gets every load."""
    seen = SimpleNamespace(taken={}, loads=[], tried=[], password=None)

    class Fake:
        """Stands in for the Postgres and MySQL targets."""

        def __init__(self, a, password):
            self.a, self.dsn, self.name = a, a.dsn or f"host={a.host}", f"fake {a.kind}"
            self.given = password or conninfo_to_dict(a.dsn).get("password", "") if a.kind == "postgres" else password
            seen.tried.append(self.given)

        def redact(self, text):
            """Like the real ones."""
            return text.replace(SECRET, "•••")

        def existing(self):
            """Fails with the password in the message if it is the wrong one."""
            if seen.password is not None and self.given != seen.password:
                raise RuntimeError(f"login failed with {SECRET}")
            return seen.taken.get(self.a.schema if self.a.kind == "postgres" else self.a.database, [])

    monkeypatch.setattr(load_tpch, "TARGETS", {"postgres": Fake, "mysql": Fake})
    monkeypatch.setattr(load_tpch, "run", lambda a, password: seen.loads.append(a) or 0)
    return seen


def test_a_server_by_typing_everything(type_in, server, capsys):
    """Enter takes the defaults, and the password isn't shown."""
    left = type_in(["2", "1", "db.example.com", "", "", "", "", "", "y"], [SECRET])
    assert script.main([]) == 0 and left == ([], [])
    a = server.loads[0]
    assert (a.kind, a.host, a.port, a.user, a.database, a.schema) == (
        "postgres", "db.example.com", 5432, "postgres", "postgres", "tpch")
    assert a.scale == 0.1 and not a.replace and server.tried == [SECRET]
    assert SECRET not in capsys.readouterr().out


def test_mysql_and_another_size(type_in, server):
    """MySQL has no schema question. A wrong answer is asked again."""
    left = type_in(["9", "2", "2", "h", "x", "3307", "me", "", "5", "-1", "0.5", "yes"], [""])
    assert script.main([]) == 0 and left == ([], [])
    a = server.loads[0]
    assert (a.kind, a.port, a.user, a.database, a.scale) == ("mysql", 3307, "me", "tpch", 0.5)


def test_a_wrong_password_is_asked_again(type_in, server, monkeypatch, capsys):
    """Before the amount of data is asked, with the earlier answers as defaults; the variable isn't tried twice."""
    server.password = SECRET
    monkeypatch.setenv(load_tpch.PASSWORD_VARIABLE, "wrong")
    left = type_in(["", "", "", "", "", "y"], [SECRET])
    options = ["--kind", "postgres", "--host", "h", "--port", "1", "--user", "u", "--database", "d", "--schema", "s"]
    assert script.main([*options, "--scale", "1"]) == 0 and left == ([], [])
    a = server.loads[0]
    assert server.tried == ["wrong", SECRET]
    assert (a.host, a.port, a.user, a.database, a.schema) == ("h", 1, "u", "d", "s")
    shown = capsys.readouterr()
    assert SECRET not in shown.out + shown.err and "login failed with •••" in shown.out


def test_a_full_url_keeps_its_options(type_in, server, capsys):
    """The kind comes from the URL, the password isn't asked, and the printed command doesn't hold it."""
    left = type_in(["", "", "y"])
    url = f"postgresql://me:{SECRET}@h/db?sslmode=verify-full"
    assert script.main(["--host", url]) == 0 and left == ([], [])
    dsn = conninfo_to_dict(server.loads[0].dsn)
    assert dsn["sslmode"] == "verify-full" and dsn["password"] == SECRET
    out = capsys.readouterr().out
    assert SECRET not in out and " -W" in out


def test_no_is_no(type_in, server, capsys):
    """Enter at the last question loads nothing."""
    type_in(["", ""], [""])
    options = ["--kind", "postgres", "--host", "h", "--port", "1", "--user", "u", "--database", "d", "--schema", "s"]
    assert script.main(options) == 0
    assert not server.loads and "Nothing was changed" in capsys.readouterr().out


@pytest.mark.parametrize("answers, schema, replace", [
    (["1"], None, None), (["2", "y"], "s", True), (["3", "free", "y"], "free", False),
    (["3", "full", "3", "free", "y"], "free", False)])
def test_tables_that_exist(type_in, server, answers, schema, replace):
    """Stop, replace, or another schema, which is checked too."""
    server.taken = {"s": ["orders"], "full": ["part"]}
    left = type_in(answers, [""])
    options = ["--kind", "postgres", "--host", "h", "--port", "1", "--user", "u", "--database", "d", "--schema", "s"]
    assert script.main([*options, "--scale", "1"]) == 0 and left == ([], [])
    assert [(a.schema, a.replace) for a in server.loads] == ([(schema, replace)] if schema else [])


@pytest.mark.parametrize("options, says", [
    ([], "--to"), (["--to", "server"], "--kind"), (["--to", "docker"], "--kind"),
    (["--to", "server", "--kind", "mysql"], "--host"), (["--kind", "mysql", "--host", "h"], "--yes"),
    (["--to", "settings"], "--settings-file"), (["--connection", "nope"], "no saved connection"),
    (["--kind", "mysql", "--host", "h", "--database", "full", "--yes"], "--replace"),
    (["--host", "mysql://h", "--user", "me", "--yes"], "--user can't be used"),
    (["--kind", "mysql", "--host", "me:pw@h", "--yes"], "can't have a login")])
def test_without_a_terminal(server, monkeypatch, capsys, options, says):
    """Every missing answer names its option, and nothing waits for input."""
    monkeypatch.setattr("builtins.input", lambda question: pytest.fail("asked something"))
    monkeypatch.setattr(test_database, "state", lambda kind: "")
    server.taken = {"full": ["orders"]}
    assert script.main(options) == 2
    assert says in capsys.readouterr().err and not server.loads


def test_all_options_need_no_terminal(server):
    """What has a default isn't needed."""
    assert script.main(["--kind", "mysql", "--host", "h", "--yes"]) == 0
    a = server.loads[0]
    assert (a.port, a.user, a.database, a.scale) == (3306, "root", "tpch", 0.1)


@pytest.mark.parametrize("options", [
    ["--to", "settings", "--host", "h"], ["--to", "server", "--connection", "x"], ["--kind", "mysql", "--schema", "s"],
    ["--settings-file", "a", "--connection", "b"], ["--kind", "mongodb"], ["--scale", "0"], ["--port", "70000"]])
def test_options_that_do_not_go_together(options):
    """Refused before anything else."""
    with pytest.raises(SystemExit) as stop:
        script.main(options)
    assert stop.value.code == 2


def write_settings(path, url="postgresql://me@shop.example.com/shop"):
    """A settings file with a password."""
    path.write_text(f'[source]\nkind = "postgres"\nurl = "{url}"\npassword = "{SECRET}"\nschema = "public"\n')


def test_the_settings_in_use(server, monkeypatch, tmp_path, type_in):
    """With the file's password, but not in its schema: that one holds the app's tables."""
    monkeypatch.setenv("PG2LAKE_CONFIG", str(tmp_path / "mine.toml"))
    write_settings(tmp_path / "mine.toml")
    assert script.main(["--to", "settings", "--yes"]) == 0
    left = type_in(["3", "1", "", "", "y"])
    assert script.main([]) == 0 and left == ([], [])
    for a in server.loads:
        assert conninfo_to_dict(a.dsn)["host"] == "shop.example.com" and a.schema == "tpch"
    assert server.tried == [SECRET, SECRET]


def test_another_settings_file(server, monkeypatch, tmp_path):
    """The variables are about another database, so they don't change it."""
    write_settings(tmp_path / "other.toml")
    monkeypatch.setenv("PG2LAKE_PG_DSN", "postgresql://wrong.example.com/x")
    before = os.environ["PG2LAKE_CONFIG"]
    assert script.main(["--settings-file", str(tmp_path / "other.toml"), "--yes"]) == 0
    assert conninfo_to_dict(server.loads[0].dsn)["host"] == "shop.example.com"
    assert os.environ["PG2LAKE_CONFIG"] == before


def test_a_saved_connection(server, type_in):
    """Its password isn't saved, so it is asked."""
    connections.add(config.make_settings(f"postgresql://me:{SECRET}@h/db"), "Shop")
    left = type_in(["y"], [SECRET])
    assert script.main(["--connection", "Shop", "--schema", "s", "--scale", "1"]) == 0 and left == ([], [])
    assert server.tried == [SECRET]


@pytest.fixture
def docker(monkeypatch):
    """A fake test_database.py: set `state` and `found`; `calls` gets what is started."""
    seen = SimpleNamespace(state="", found=[], calls=[])
    monkeypatch.setattr(test_database, "state", lambda kind: seen.state)
    monkeypatch.setattr(test_database, "up", lambda *args: seen.calls.append(("up", *args)))
    monkeypatch.setattr(test_database, "docker", lambda *args: seen.calls.append(args))
    monkeypatch.setattr(test_database, "port_in_use", lambda kind: 5433)
    monkeypatch.setattr(test_database, "wait_until_ready", lambda kind, port: seen.found)
    return seen


def test_a_new_docker_database(type_in, docker):
    """Only the kind and the amount are asked."""
    left = type_in(["1", "2", "2", "y"])
    assert script.main([]) == 0 and left == ([], [])
    assert docker.calls == [("up", "mysql", None, 0.1)]


def test_the_docker_database_that_is_there(type_in, docker, server):
    """A stopped one is started. Its data stays unless the user replaces it, and then the chosen amount is loaded."""
    docker.state, docker.found = "exited", ["orders"]
    type_in(["1"])
    assert script.main(["--to", "docker", "--kind", "postgres"]) == 0 and not server.loads
    type_in(["2", "3", "y"])
    assert script.main(["--to", "docker", "--kind", "postgres"]) == 0
    a = server.loads[0]
    assert (a.host, a.port, a.schema, a.scale, a.replace) == ("127.0.0.1", 5433, "public", 1.0, True)
    assert all(call[0] == "start" for call in docker.calls)


@pytest.mark.skipif(not os.environ.get("PG2LAKE_TEST_PG"), reason="set PG2LAKE_TEST_PG to a disposable Postgres")
def test_real_postgres(type_in, capsys):
    """Load by URL, then replace through the questions."""
    dsn = os.environ["PG2LAKE_TEST_PG"]
    with psycopg.connect(dsn, autocommit=True) as conn:
        try:
            assert script.main(["--host", dsn, "--schema", NAME, "--scale", "0.01", "--yes"]) == 0, capsys.readouterr().err
            conn.execute(f"DELETE FROM {NAME}.region")
            type_in(["2", "y"])
            assert script.main(["--host", dsn, "--schema", NAME, "--scale", "0.01"]) == 0
            assert conn.execute(f"SELECT count(*) FROM {NAME}.region").fetchone() == (5,)
        finally:
            conn.execute(f"DROP SCHEMA IF EXISTS {NAME} CASCADE")


@pytest.mark.skipif(not os.environ.get("PG2LAKE_TEST_MYSQL"), reason="set PG2LAKE_TEST_MYSQL to a disposable MySQL")
def test_real_mysql(tmp_path, capsys):
    """Load through a settings file, whose address becomes a complete one for load_tpch.py."""
    from pg2lake.sources.mysql import source as mysql

    parts = mysql._parse(os.environ["PG2LAKE_TEST_MYSQL"])
    (tmp_path / "my.toml").write_text(f'[source]\nkind = "mysql"\nurl = "mysql://{parts["user"]}@{parts["host"]}:{parts["port"]}"\n'
                                      f'password = "{parts["password"]}"\n')
    target = load_tpch.MySQL(SimpleNamespace(kind="mysql", dsn=mysql.build_dsn(os.environ["PG2LAKE_TEST_MYSQL"]), database=NAME), "")
    try:
        options = ["--settings-file", str(tmp_path / "my.toml"), "--database", NAME, "--scale", "0.01", "--yes"]
        assert script.main(options) == 0, capsys.readouterr().err
        assert target.existing() == list(load_tpch.TABLES) and target.count("region") == 5
    finally:
        con = duckdb.connect()
        target.attach(con)
        con.execute("CALL mysql_execute('src', ?)", [f"DROP DATABASE IF EXISTS {NAME}"]).fetchall()
