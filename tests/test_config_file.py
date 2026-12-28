"""pg2lake.toml: what it sets, what wins over it, and its password staying where it belongs. No database."""

import stat
import subprocess
import tomllib
from pathlib import Path

import pytest

from pg2lake.cli import main as cli
from pg2lake.connection import config, config_file
from pg2lake.connection.config import NoDatabase, get_settings, make_settings, to_environment
from pg2lake.query import engines

PW = "p@ss'w:rd/ 1"
FILE = f'''
[source]
kind = "postgres"
url = "postgresql://me@db.example.com/shop"
password = "{PW}"
schema = "app"
[folders]
home = "data"
[engines]
spark_url = "sc://spark.example.com:1"
'''


@pytest.fixture(autouse=True)
def folder(tmp_path, monkeypatch):
    """An empty start folder with no PG2LAKE_* variables."""
    for k in ("CONFIG", "PASSWORD", "KIND", "PG_DSN", "PG_SCHEMA", "HOME", "OUT", "WAREHOUSE", "NAMESPACE", "SPARK_URL"):
        monkeypatch.delenv(f"PG2LAKE_{k}", raising=False)
    monkeypatch.setattr(config, "_START_DIR", str(tmp_path))
    return tmp_path


def password(settings):
    from psycopg.conninfo import conninfo_to_dict

    return conninfo_to_dict(settings.dsn).get("password")


def test_everything_comes_from_the_file(folder):
    (folder / "pg2lake.toml").write_text(FILE)
    s = get_settings()
    assert (config.describe(s), s.schema, password(s)) == ("me@db.example.com:5432/shop", "app", PW)
    assert s.home == (folder / "data").resolve() and s.warehouse == s.home / "warehouse"
    assert config.spark_url() == "sc://spark.example.com:1" and not engines.spark_reachable("sc://localhost:1")


def test_options_then_environment_then_file(folder, monkeypatch):
    (folder / "pg2lake.toml").write_text(FILE)
    monkeypatch.setenv("PG2LAKE_PASSWORD", "from env")
    monkeypatch.setenv("PG2LAKE_PG_SCHEMA", "envschema")
    monkeypatch.setenv("PG2LAKE_OUT", str(folder / "envout"))
    monkeypatch.setenv("PG2LAKE_SPARK_URL", "sc://env:1")
    s = get_settings()
    assert (password(s), s.schema, s.out_dir) == ("from env", "envschema", (folder / "envout").resolve())
    assert s.warehouse == (folder / "data" / "warehouse").resolve() and config.spark_url() == "sc://env:1"
    s = make_settings(password="typed", schema="typed", home=folder / "typed")
    assert (password(s), s.schema, s.out_dir) == ("typed", "typed", (folder / "typed" / "out").resolve())


def test_the_password_only_goes_to_its_own_database(folder, monkeypatch):
    (folder / "pg2lake.toml").write_text(FILE)
    s = make_settings("postgresql://me@other.example.com/shop")
    assert password(s) is None and s.schema == "public" and s.home.parent.name == "pg2lake-data"
    monkeypatch.setenv("PG2LAKE_PG_DSN", "postgresql://me@other.example.com/shop")
    assert password(get_settings()) is None and get_settings().schema == "public"
    monkeypatch.setenv("PG2LAKE_PASSWORD", "for the env url")
    assert password(get_settings()) == "for the env url"
    assert password(make_settings("postgresql://me@third.example.com/shop")) is None


def test_another_process_gets_the_same_settings(folder, monkeypatch):
    (folder / "pg2lake.toml").write_text(FILE)
    monkeypatch.setenv("PG2LAKE_PASSWORD", "not this one")
    s = make_settings("mysql://me:right@h/other", kind="mysql")
    for k, v in to_environment(s).items():
        monkeypatch.setenv(k, v)
    assert get_settings() == s


def test_mysql_from_the_file(folder):
    (folder / "pg2lake.toml").write_text('[source]\nkind = "mysql"\nurl = "mysql://me@h/shop"\npassword = \'a\\b"c\'\n')
    s = get_settings()
    assert (s.kind, s.schema) == ("mysql", "shop") and config.sources.mysql.source._parse(s.dsn)["password"] == 'a\\b"c'


@pytest.mark.parametrize("text, message", [
    ('[source]\npasword = "hunter22"', "unknown setting 'pasword'"), ('password = "hunter22"', "unknown section"),
    ('[source]\npassword = hunter22', "not valid TOML"), ('[source]\npassword = "hunter22"', "no url"),
    ('[source]\nurl = "postgresql://h/d"\npassword = 22222222', "text in quotes"), ('[surce]\n', "unknown section")])
def test_mistakes_are_refused_without_showing_the_password(folder, text, message, capsys):
    (folder / "pg2lake.toml").write_text(text)
    with pytest.raises(SystemExit) as e:
        cli.main(["tables"])
    err = capsys.readouterr().err
    assert e.value.code == 2 and message in err and "pg2lake.toml" in err
    assert "hunter22" not in err and "22222222" not in err


def test_no_database_says_what_to_do(folder, monkeypatch):
    with pytest.raises(NoDatabase, match="config --init"):
        get_settings()
    monkeypatch.setenv("PG2LAKE_CONFIG", "missing.toml")
    with pytest.raises(ValueError, match="doesn't exist"):
        get_settings()


def test_init_and_show(folder, capsys):
    cli.main(["config", "--init"])
    file = folder / "pg2lake.toml"
    assert stat.S_IMODE(file.stat().st_mode) == 0o600
    with pytest.raises(SystemExit):
        cli.main(["config", "--init"])                              # never replaces a file
    file.write_text(FILE)
    capsys.readouterr()
    cli.main(["config"])
    out = capsys.readouterr().out
    assert "me@db.example.com:5432/shop" in out and "spark.example.com" in out and PW not in out
    assert "chmod" not in out
    file.chmod(0o644)
    cli.main(["config"])
    assert "chmod 600" in capsys.readouterr().out


def test_template_lists_every_setting():
    text = (Path(config_file.__file__).with_name("pg2lake.example.toml")).read_text()
    assert tomllib.loads(text) == {"source": {"kind": "postgres"}, "folders": {}, "s3": {}, "engines": {}}
    lines = [x.removeprefix("# ") for x in text.splitlines() if " = " in x and (x.startswith("# ") or x[0].isalpha())]
    found = tomllib.loads("\n".join(x for x in text.splitlines() if x.startswith("[")))
    assert set(found) == set(config_file.SETTINGS)
    assert {x.split(" = ")[0] for x in lines} == {name for names in config_file.SETTINGS.values() for name in names}


def test_the_repository_ignores_it():
    ignored = (Path(__file__).parent.parent / ".gitignore").read_text().splitlines()
    assert "pg2lake.toml" in ignored and ".env" in ignored


def test_interface_starts_without_a_database(monkeypatch):
    seen = {}
    monkeypatch.setattr(subprocess, "call", lambda cmd, env: seen.update(env) or 0)
    with pytest.raises(SystemExit) as e:
        cli.main(["ui"])
    assert e.value.code == 0 and "PG2LAKE_PG_DSN" not in seen
