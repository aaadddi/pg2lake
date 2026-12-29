"""scripts/load_tpch_cli.py: its questions, with typed answers, and what it does without a terminal.

The real loads need the servers of test_load_tpch.py, and make and delete a schema or database of their own there.
"""

import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import duckdb
import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

from pg2lake.connection import config, connections
from pg2lake.sources.mysql import source as mysql
from pg2lake.sources.postgres import source as postgres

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
            parse = conninfo_to_dict if a.kind == "postgres" else mysql._parse
            self.given = password or (parse(a.dsn).get("password", "") if a.dsn else "")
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
    (["--host", "mysql://h", "--schema", "s", "--yes"], "--schema can't be used"),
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


def write_source(path, **source):
    """A settings file with this [source]."""
    path.write_text("[source]\n" + "".join(f"{name} = {json.dumps(value, ensure_ascii=False)}\n"
                                           for name, value in source.items()), encoding="utf-8")


def write_settings(path):
    """A settings file with a password."""
    write_source(path, kind="postgres", url="postgresql://me@shop.example.com/shop", password=SECRET, schema="public")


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
    left = type_in(["y"], [SECRET])          # its password isn't saved
    assert script.main(["--connection", "Shop", "--schema", "s", "--scale", "1"]) == 0 and left == ([], [])
    assert server.tried == [SECRET]


def test_settings_without_a_password(server, monkeypatch, tmp_path, type_in):
    """It comes from the variable or is typed; a wrong one is asked again when the same database is chosen."""
    file = tmp_path / "bare.toml"
    file.write_text('[source]\nkind = "mysql"\nurl = "mysql://me@h"\n')
    monkeypatch.setenv(load_tpch.PASSWORD_VARIABLE, SECRET)
    assert script.main(["--settings-file", str(file), "--yes"]) == 0
    assert server.tried == [SECRET]
    monkeypatch.delenv(load_tpch.PASSWORD_VARIABLE)
    server.password = SECRET
    monkeypatch.setenv("PG2LAKE_CONFIG", str(tmp_path / "wrong.toml"))
    (tmp_path / "wrong.toml").write_text('[source]\nurl = "postgresql://me@h/db"\npassword = "old-wrong"\n')
    left = type_in(["1", "", "1", "", "y"], [SECRET])
    assert script.main(["--to", "settings", "--scale", "1"]) == 0 and left == ([], [])
    assert server.tried[-2:] == ["old-wrong", SECRET]


def test_a_wrong_password_in_the_settings_can_be_left_out(server, monkeypatch, tmp_path, type_in):
    """Enter means none, not the wrong one again. The passphrase of a TLS key stays."""
    server.password = ""
    monkeypatch.setenv("PG2LAKE_CONFIG", str(tmp_path / "wrong.toml"))
    write_source(tmp_path / "wrong.toml", url="postgresql://me@h/db?sslpassword=key", password="old-wrong")
    left = type_in(["1", "", "1", "", "y"], [""])
    assert script.main(["--to", "settings", "--scale", "1"]) == 0 and left == ([], [])
    assert server.tried == ["old-wrong", ""] and conninfo_to_dict(server.loads[0].dsn)["sslpassword"] == "key"
    assert not script.has_password("mysql", script.with_password("mysql", "host=h password=x", ""))


def test_settings_from_the_menu_refuse_the_same_options(server, type_in):
    """Like --to settings does: the options name another database."""
    type_in(["3"])
    with pytest.raises(SystemExit) as stop:
        script.main(["--kind", "postgres", "--port", "6543", "--user", "alice"])
    assert stop.value.code == 2 and not server.tried


def test_a_key_passphrase_is_not_the_password(server, type_in):
    """The password is still asked."""
    left = type_in(["", "y"], [SECRET])
    assert script.main(["--host", "postgresql://me@h/db?sslpassword=other", "--scale", "1"]) == 0 and left == ([], [])
    assert server.tried == [SECRET]


def test_a_damaged_list_of_connections(server, monkeypatch, tmp_path, type_in, capsys):
    """Doesn't get in the way of a settings file, and is said once in the menu, not over and over."""
    (tmp_path / "pg2lake-data").mkdir()
    (tmp_path / "pg2lake-data" / "connections.json").write_text("{damaged")
    write_settings(tmp_path / "other.toml")
    assert script.main(["--settings-file", str(tmp_path / "other.toml"), "--yes"]) == 0
    assert script.main(["--connection", "Shop", "--yes"]) == 2
    assert "connections.json" in capsys.readouterr().err
    left = type_in(["1", str(tmp_path / "other.toml"), "", "y"])
    assert script.main(["--connection", "Shop", "--scale", "1"]) == 0 and left == ([], [])
    assert capsys.readouterr().out.count("saved connections can't be used") == 1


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


@pytest.mark.parametrize("code", [1, 2])
def test_a_failed_docker_load_keeps_its_exit_code(monkeypatch, code):
    """1 when the counts differ. The new container is deleted either way."""
    calls = []
    monkeypatch.setattr(test_database, "state", lambda kind: "")
    monkeypatch.setattr(test_database, "docker", lambda *args: calls.append(args[0]) or "127.0.0.1:5433")
    monkeypatch.setattr(test_database, "wait_until_ready", lambda kind, port: [])
    # Its own load_tpch: test_load_tpch.py loads the script again under the same name, so it can be another module.
    monkeypatch.setattr(test_database.load_tpch, "main", lambda options: code)
    monkeypatch.setenv(load_tpch.PASSWORD_VARIABLE, "")
    assert script.main(["--to", "docker", "--kind", "postgres", "--yes"]) == code and calls[-1] == "rm"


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
def test_real_postgres(type_in, tmp_path, capsys):
    """Load through a settings file, then replace through the questions."""
    dsn = postgres.build_dsn(os.environ["PG2LAKE_TEST_PG"])
    write_source(tmp_path / "pg.toml", kind="postgres", url=dsn)
    options = ["--settings-file", str(tmp_path / "pg.toml"), "--schema", NAME, "--scale", "0.01"]
    with psycopg.connect(dsn, autocommit=True) as conn:
        try:
            assert script.main([*options, "--yes"]) == 0, capsys.readouterr().err
            conn.execute(f"DELETE FROM {NAME}.region")
            type_in(["2", "y"], [] if script.has_password("postgres", dsn) else [""])
            assert script.main(options) == 0
            assert conn.execute(f"SELECT count(*) FROM {NAME}.region").fetchone() == (5,)
        finally:
            conn.execute(f"DROP SCHEMA IF EXISTS {NAME} CASCADE")


@pytest.mark.skipif(not os.environ.get("PG2LAKE_TEST_MYSQL"), reason="set PG2LAKE_TEST_MYSQL to a disposable MySQL")
def test_real_mysql(tmp_path, capsys):
    """Load through a settings file, whose address becomes a complete one for load_tpch.py."""
    dsn = mysql.build_dsn(os.environ["PG2LAKE_TEST_MYSQL"])
    write_source(tmp_path / "my.toml", kind="mysql", url=mysql.without_password(dsn),
                 password=mysql._parse(dsn).get("password", ""))
    target = load_tpch.MySQL(SimpleNamespace(kind="mysql", dsn=dsn, database=NAME), "")
    try:
        options = ["--settings-file", str(tmp_path / "my.toml"), "--database", NAME, "--scale", "0.01", "--yes"]
        assert script.main(options) == 0, capsys.readouterr().err
        assert target.existing() == list(load_tpch.TABLES) and target.count("region") == 5
    finally:
        con = duckdb.connect()
        target.attach(con)
        con.execute("CALL mysql_execute('src', ?)", [f"DROP DATABASE IF EXISTS {NAME}"]).fetchall()
