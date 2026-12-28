"""MySQL URLs and key=value strings: nothing is misread or ignored, and errors never show the password. No database."""

import pytest

from pg2lake.connection.config import build_dsn, make_settings, redact
from pg2lake.sources.mysql import source as mysql

NASTY = "p@ss/w:rd?# 'a\\ \"b=%40"


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for k in ("KIND", "PG_DSN", "PG_SCHEMA", "HOME", "OUT", "WAREHOUSE", "NAMESPACE"):
        monkeypatch.delenv(f"PG2LAKE_{k}", raising=False)


def dsn(url, password=None):
    return build_dsn(url, password, "mysql")


def test_url_is_read_in_full():
    parts = mysql._parse("mysql://me%40corp:p%40ss@db.example.com:3307/shop?ssl-mode=REQUIRED&connect_timeout=5")
    assert parts == {"host": "db.example.com", "port": "3307", "user": "me@corp", "password": "p@ss", "database": "shop",
                     "ssl_mode": "required", "connect_timeout": "5"}
    assert mysql._parse("mariadb://me:a@b@[::1]/")["host"] == "::1"
    assert mysql._parse("mysql://me:a@b@h")["password"] == "a@b"
    assert dsn("mysql://h") == "host=h port=3306"


def test_any_password_survives_a_round_trip():
    text = dsn("mysql://me@h/shop", NASTY)
    assert mysql._parse(text)["password"] == NASTY and dsn(text) == text
    # DuckDB's reader only understands double quotes
    assert dsn("host=h user=me password='sp ace'") == 'host=h user=me password="sp ace" port=3306'


@pytest.mark.parametrize("text", [
    "mysql://me:secret/pw@h/shop", "mysql://me:secret?pw@h/shop", "mysql://me:secret#pw@h/shop",
    "mysql://me:secret@h:port/shop", "mysql://me:secret[pw@h", "postgresql://me:secret@h/shop", "mysql://me:secret@/shop",
    "user=me password=secret", "host=h password=some secret", "host=h password='it's secret'",
    "host=h password=some secret=1", "mysql://me:secret@h/shop?sslmod=require", "mysql://me:secret@h/shop?ssl_mode=on"])
def test_mistakes_are_refused_without_showing_the_password(text):
    with pytest.raises(ValueError) as e:
        dsn(text)
    assert "secret" not in str(e.value)


def test_tls_settings_that_would_verify_nothing_are_refused():
    assert "ssl_mode=required" in dsn("mysql://h/db?sslmode=require")
    assert "ssl_mode=verify_ca" in dsn("mysql://h/db?ssl_ca=/ca.pem")       # DuckDB ignores ssl_ca without a mode
    for options in ("ssl_mode=verify_ca", "ssl_mode=verify_identity&ssl_ca=/ca.pem"):
        with pytest.raises(ValueError, match="verif"):
            dsn(f"mysql://h/db?{options}")


def test_password_is_removed_from_messages():
    for password in (NASTY, "abc", 'dq"x'):
        text = dsn("mysql://me@h/shop", password)
        out = redact(f"Failed to connect with parameters {text}: denied", text, "mysql")
        assert password not in out and mysql._escape(password) not in out and "denied" in out
    assert "password" not in mysql.without_password(dsn("host=h passwd=abc"))


def test_database_comes_from_the_url(monkeypatch):
    def schema(url=None, given=None):
        return make_settings(url, schema=given, kind="mysql").schema

    assert schema("mysql://me@h/shop") == schema("host=h dbname=shop") == "shop"
    assert schema("mysql://me@h/shop", "other") == "other"
    assert "shop" not in make_settings("mysql://me@h/shop", kind="mysql").dsn
    with pytest.raises(ValueError, match="Which MySQL database"):
        schema("mysql://me@h")
    monkeypatch.setenv("PG2LAKE_PG_DSN", "mysql://me@h/fromenv")
    assert schema() == "fromenv" and schema("mysql://me@h/shop") == "shop"
    monkeypatch.setenv("PG2LAKE_PG_SCHEMA", "envschema")
    assert schema() == schema("mysql://me@h") == "envschema" and schema("mysql://me@h/shop") == "shop"
