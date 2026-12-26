"""Connecting to any Postgres: URLs, passwords that stay secret, one folder per database."""

import datetime as dt
from pathlib import Path

import pytest

from pg2lake.cli import main as cli
from pg2lake.cli.common import CONNECTION
from pg2lake.connection.config import build_dsn, default_home, describe, make_settings, redact, source_id
from pg2lake.copies import catalog

PW = "p@ss'w:rd/ 1"


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for k in ("KIND", "PG_DSN", "PG_SCHEMA", "HOME", "OUT", "WAREHOUSE", "NAMESPACE"):
        monkeypatch.delenv(f"PG2LAKE_{k}", raising=False)


def _parts(dsn):
    from psycopg.conninfo import conninfo_to_dict

    return conninfo_to_dict(dsn)


def test_url_and_separate_password():
    d = _parts(build_dsn("postgresql://me@db.example.com:6543/shop?sslmode=require", PW))
    assert (d["user"], d["host"], str(d["port"]), d["dbname"], d["sslmode"]) == \
        ("me", "db.example.com", "6543", "shop", "require")
    assert d["password"] == PW                                       # no percent-encoding needed
    assert _parts(build_dsn("postgresql://me:old@h/db", "new"))["password"] == "new"
    assert _parts(build_dsn("postgresql://me:p%40ss@h/db"))["password"] == "p@ss"
    assert _parts(build_dsn("host=h dbname=db"))["host"] == "h"


def test_password_is_never_shown():
    s = make_settings("postgresql://me@h/db", PW, "app")
    assert PW not in repr(s) and "password" not in repr(s)
    assert describe(s) == "me@h:5432/db"
    assert PW not in source_id(s)
    # DuckDB quotes the whole connection string when it can't connect
    assert PW not in redact(f'Unable to connect to Postgres at "{s.dsn}"', s.dsn)
    with pytest.raises(ValueError) as e:
        build_dsn("http://me:secretpw@h/db")
    assert "secretpw" not in str(e.value)


def test_each_database_gets_its_own_folder():
    def home(url, schema="public"):
        return make_settings(url, schema=schema).home

    a, b = home("postgresql://u@h1/shop"), home("postgresql://u@h2/shop")
    assert a != b and a != home("postgresql://u@h1/shop", "app")
    assert a == home("postgresql://other:pw@h1:5432/shop")           # same database, other login
    assert a.parent.name == "pg2lake-data" and a.name.startswith("h1-shop-public-")
    # the README's local Postgres keeps out/ and warehouse/ in the start folder, however it's written
    start = default_home("host=localhost dbname=postgres", "public")
    assert home("postgresql://postgres:pg@127.0.0.1:5432/postgres") == start == Path.cwd()


def test_explicit_home_wins(tmp_path, monkeypatch):
    monkeypatch.setenv("PG2LAKE_OUT", "/elsewhere")
    s = make_settings("postgresql://u@h/db", home=tmp_path)
    assert s.out_dir == (tmp_path / "out").resolve()


def test_second_database_cannot_overwrite_the_first(tmp_path):
    catalog.claim(tmp_path / "warehouse", "h1:5432/shop schema public")
    catalog.claim(tmp_path / "warehouse", "h1:5432/shop schema public")
    with pytest.raises(ValueError, match="already holds copies of h1"):
        catalog.claim(tmp_path / "warehouse", "h2:5432/shop schema public")


def test_cli_reports_an_unreachable_server(capsys):
    with pytest.raises(SystemExit) as e:
        cli.main(["tables", "--url", f"postgresql://me:hunter22@localhost:1/db"])
    err = capsys.readouterr().err
    assert e.value.code == 2 and "can't reach Postgres at me@localhost:1/db" in err and "hunter22" not in err
    assert CONNECTION == {}


def test_timestamps_compare_as_moments():
    from pg2lake.query.compare import _norm

    ist = dt.timezone(dt.timedelta(hours=5, minutes=30))
    utc = dt.datetime(2024, 1, 1, 1, 0, tzinfo=dt.timezone.utc)
    assert _norm(utc) == _norm(dt.datetime(2024, 1, 1, 6, 30, tzinfo=ist)) == _norm(dt.datetime(2024, 1, 1, 1, 0))
    assert _norm(utc) != _norm(dt.datetime(2024, 1, 1, 1, 0, tzinfo=ist))   # a real shift still shows
