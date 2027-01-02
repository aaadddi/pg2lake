"""The interface's home page: the list of connections, making one, opening and leaving it."""

import os
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

import pg2lake
from pg2lake import sources
from pg2lake.connection import config, connections
from pg2lake.connection.config import make_settings

PG = os.environ.get("PG2LAKE_TEST_CDC_PG") or os.environ.get("PG2LAKE_TEST_PG")
PW = "s3cret pw"


@pytest.fixture(autouse=True)
def folder(tmp_path, monkeypatch):
    """An empty start folder, with no database configured and nothing at the default address."""
    for k in ("KIND", "PG_DSN", "PG_SCHEMA", "HOME", "OUT", "WAREHOUSE", "NAMESPACE"):
        monkeypatch.delenv(f"PG2LAKE_{k}", raising=False)
    monkeypatch.setattr(config, "_START_DIR", tmp_path)
    monkeypatch.setattr("pg2lake.ui.views.home._start", lambda: None)
    return tmp_path


def app():
    at = AppTest.from_file(str(Path(pg2lake.__file__).parent / "ui" / "app.py"), default_timeout=60)
    at.run()
    assert not at.exception
    return at


def click(at, key_or_label):
    next(b for b in at.button if key_or_label in (b.key, b.label)).click()
    at.run()
    assert not at.exception, at.exception
    return at


def fill(at, **values):
    for label, v in values.items():
        next(t for t in at.text_input if t.label.startswith(label)).input(v)
    return click(at, "Connect")


@pytest.mark.parametrize("kind, url", [
    ("postgres", "postgresql://me:s3cret%20pw@db.example.com/shop?sslmode=require"),
    ("mysql", "host=db.example.com user=me password='s3cret pw'")])
def test_saved_without_the_password(folder, kind, url):
    s = make_settings(url, schema="app", kind=kind)
    c = connections.add(s, "Shop")
    text = (folder / "pg2lake-data" / "connections.json").read_text()
    assert "s3cret" not in text and "password=" not in text
    assert connections.load() == [c] and c.needs_password
    again = c.settings(PW)
    assert sources.get(kind).without_password(again.dsn) == sources.get(kind).without_password(s.dsn) != again.dsn
    assert (again.schema, again.home, again.kind) == (s.schema, s.home, kind)
    connections.add(s, "Renamed")                                    # the same database again: one entry
    assert [x.name for x in connections.load()] == ["Renamed"]
    connections.remove(c.id)
    assert connections.load() == []


def test_first_visit_offers_a_new_connection_and_its_types():
    at = app()
    assert at.title[0].value == "Connections" and [b.label for b in at.button] == ["New connection"]
    click(at, "New connection")
    state = {b.key: b.disabled for b in at.button if (b.key or "").startswith("type_")}
    assert not state["type_Postgres"] and not state["type_MySQL"] and state["type_MongoDB"]
    click(at, "type_MySQL")
    assert at.title[0].value == "Connections" and at.subheader[-1].value == "🐬 Connect to MySQL"      # over the list
    fill(at, URL="mysql://root@localhost:1", Password=PW, Database="shop")
    assert at.error and PW not in at.error[0].value and connections.load() == []
    click(at, "Back")
    assert not at.text_input and "type_MySQL" in {b.key for b in at.button}


def test_unreachable_and_locked_connections_are_listed():
    connections.add(make_settings("postgresql://me@localhost:1/gone"), "Gone")
    connections.add(make_settings(f"postgresql://me@localhost:1/locked", PW, "app"), "Locked")
    at = app()
    assert dict(at.dataframe[0].value[["name", "status"]].values) == {"🐘 Gone": "Not reachable",
                                                                      "🐘 Locked": "Password needed"}
    assert PW not in str(at.caption) and "Gone can't be reached" in at.caption[0].value
    at.selectbox[0].select_index(1).run()
    click(at, "Remove")
    assert [c.name for c in connections.load()] == ["Gone"] and "Removed Locked" in at.success[0].value
    connections._path().write_text("{broken")
    assert "can't be read" in app().error[0].value


def test_archive_and_restore(press, monkeypatch):
    for name in ("one", "two"):
        connections.add(make_settings(f"postgresql://me@localhost:1/{name}"), name)
    at = app()
    click(at, "Archive")
    assert [c.archived for c in connections.load()] == [True, False] and "Archived one" in at.success[0].value
    assert [list(d.value["name"]) for d in at.dataframe] == [["🐘 two"], ["🐘 one"]]
    assert "status" not in at.dataframe[1].value and not any("one" in c.value for c in at.caption)      # not contacted
    click(at, "Archive")
    assert at.subheader[0].value == "No connections yet" and len(at.dataframe[0].value) == 2
    press(at, 1)
    assert "Restored two" in at.success[0].value
    assert [list(d.value["name"]) for d in at.dataframe] == [["🐘 two"], ["🐘 one"]]
    connections.add(make_settings("postgresql://me@localhost:1/one"), "one")                 # connecting again restores it
    assert not any(c.archived for c in connections.load())


def test_the_connection_from_the_settings_can_be_archived(monkeypatch, press):
    start = make_settings("postgresql://me@localhost:1/start", PW)
    monkeypatch.setattr("pg2lake.ui.views.home._start", lambda: start)
    at = app()
    assert not any(b.label == "Remove" for b in at.button)
    click(at, "Archive")
    c, = connections.load()
    assert c.archived and PW not in connections._path().read_text() and at.subheader[0].value == "No connections yet"
    press(at)
    assert at.dataframe[0].value["status"].tolist() == ["Not reachable"]             # its password is still known


def test_a_list_saved_by_an_earlier_version_still_opens():
    connections.add(make_settings("postgresql://me@localhost:1/old"), "old")
    text = connections._path().read_text()
    connections._path().write_text(text.replace(',\n    "archived": false', ""))
    assert "archived" not in connections._path().read_text() and not connections.load()[0].archived


@pytest.mark.skipif(not PG, reason="set PG2LAKE_TEST_CDC_PG or PG2LAKE_TEST_PG to a disposable Postgres")
def test_connect_open_leave_and_unlock(folder, press):
    import psycopg
    from psycopg.conninfo import conninfo_to_dict

    schema, parts = f"home_{os.getpid()}", conninfo_to_dict(PG)
    url = f"postgresql://{parts['user']}@{parts['host']}:{parts['port']}/{parts['dbname']}"
    with psycopg.connect(PG, autocommit=True) as con:
        con.execute(f"CREATE SCHEMA {schema}; CREATE TABLE {schema}.t AS SELECT 1 AS id")
        try:
            at = click(click(app(), "New connection"), "type_Postgres")
            fill(at, URL=url, Password=parts["password"], Schema="nothing_here")
            assert "has no tables" in at.error[0].value and schema in at.error[0].value
            fill(at, Name="Shop", Schema=schema)
            assert at.success[0].value == "Connected to Shop"
            c, = connections.load()
            assert at.dataframe[0].value[["status", "tables"]].values.tolist() == [["Connected", "1"]]

            press(at)
            assert at.title[0].value == "Overview" and at.selectbox[0].options == ["🐘 Shop"] and at.metric[0].value == "1"
            assert {b.key for b in at.button} >= {f"open_{p}" for p in
                                                  ("Convert", "Replication", "Query", "Benchmark", "Storage", "Table maintenance")}
            click(at, "open_Convert")
            assert at.title[0].value == "Convert"

            fresh = app()                              # a refresh forgets the password, not the connection
            press(fresh)                               # asks for the password
            fresh.text_input[0].input("wrong")
            click(fresh, "Open")
            assert fresh.error and "settings" not in fresh.session_state
            fresh.text_input[0].input(parts["password"])
            click(fresh, "Open")
            assert fresh.title[0].value == "Overview"
        finally:
            con.execute(f"DROP SCHEMA {schema} CASCADE")


@pytest.mark.skipif(not PG, reason="set PG2LAKE_TEST_CDC_PG or PG2LAKE_TEST_PG to a disposable Postgres")
def test_switching_the_source_on_a_page(press):
    """The box at the top right opens another connection, asks for its password first, and stays on the page."""
    import psycopg
    from psycopg.conninfo import conninfo_to_dict
    from test_app_history import go_to

    password, names = conninfo_to_dict(PG)["password"], {n: f"{n}_{os.getpid()}" for n in ("one", "two")}
    with psycopg.connect(PG, autocommit=True) as con:
        try:
            for name, schema in names.items():
                con.execute(f"CREATE SCHEMA {schema}; CREATE TABLE {schema}.{name}_t AS SELECT 1 AS id")
                s = make_settings(PG, schema=schema)
                connections.add(s, name)
                with pg2lake.connect(PG, schema=schema, home=s.home) as lake:
                    lake.convert(f"{name}_t")
            one, two = (c.id for c in connections.load())
            at = app()
            press(at)
            at.text_input[0].input(password)
            click(at, "Open")
            go_to(at, "verify")
            assert at.selectbox[0].options == ["🐘 one", "🐘 two"] and at.dataframe[0].value["table"].tolist() == ["one_t"]
            assert names["one"] in at.caption[0].value.replace("\\", "") and password not in at.caption[0].value

            at.selectbox[0].select(two).run()                          # never opened here: its password is needed
            assert at.selectbox[0].value == one and at.dataframe[0].value["table"].tolist() == ["one_t"]
            at.text_input[0].input("wrong")
            click(at, "Open")
            assert at.error and at.selectbox[0].value == one
            at.text_input[0].input(password)
            click(at, "Open")
            assert at.title[0].value == "Verify" and at.selectbox[0].value == two
            assert at.dataframe[0].value["table"].tolist() == ["two_t"]
            at.selectbox[0].select(one).run()                          # known by now
            assert at.title[0].value == "Verify" and at.dataframe[0].value["table"].tolist() == ["one_t"]
            assert not at.text_input
        finally:
            for schema in names.values():
                con.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
