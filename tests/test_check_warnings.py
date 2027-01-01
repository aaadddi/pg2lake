"""A requirement that is met can still have a warning (changes.Check.warning): the command line and the page show it."""

import shlex
from types import SimpleNamespace

import pytest

from pg2lake.cli import cdc_actions
from pg2lake.sources.changes import Check

FOUND = [Check("log retention", True, "3 days", "the log is kept for 3 days"), Check("table a", True, "key: id"),
         Check("table b", True, "key: id", "b may be out of date")]


@pytest.fixture
def cdc(monkeypatch):
    """A CDC whose checks are FOUND, without a database."""
    monkeypatch.setattr("pg2lake.cdc.main.CDC.check", lambda self, tables, publication="": FOUND)


def test_the_command_line_shows_warnings(cdc, capsys, tmp_path):
    """Under the requirement, and the exit code stays 0."""
    from pg2lake.connection.config import make_settings

    cdc_actions._check(make_settings("postgresql://me@127.0.0.1:1/x", home=tmp_path), SimpleNamespace(tables=["a", "b"], publication=""))
    lines = capsys.readouterr().out.splitlines()
    assert lines[1] == "  ⚠ the log is kept for 3 days" and lines[-1] == "  ⚠ b may be out of date" and len(lines) == 5


@pytest.mark.parametrize("given", [{}, {"url": "postgresql://me:secret@db/x"}, {"ask_password": True}, {"schema": "shop"}, {"home": "x"}])
def test_the_next_command_mentions_connection_options(capsys, given):
    """Without them it could ask another database, or fail to log in. They aren't repeated, because an address can have a password."""
    cdc = SimpleNamespace(setup_sql=lambda tables, publication: (["GRANT ...;"], "p"))
    args = {"tables": ["a"], "publication": "p", "url": None, "ask_password": False, "schema": None, "home": None} | given
    cdc_actions._print_setup_sql(cdc, SimpleNamespace(**args))
    out = capsys.readouterr().out
    assert ("same connection options" in out) == bool(given) and "pg2lake cdc check a --publication=p" in out and "secret" not in out


@pytest.mark.parametrize("tables, publication", [(["a", "b c"], "p"), (["a"], "-p"), (["-t", "b"], "-p"), (["--url"], ""), ([], "p")])
def test_the_next_command_can_be_run(capsys, monkeypatch, tables, publication):
    """Read by the real command line, it asks for the same tables and publication, whatever they are called."""
    from pg2lake.cli import main

    cdc = SimpleNamespace(setup_sql=lambda tables, name: (["GRANT ...;"], publication))
    cdc_actions._print_setup_sql(cdc, SimpleNamespace(tables=tables, publication="", url=None, ask_password=False, schema=None, home=None))
    command = shlex.split(capsys.readouterr().out.splitlines()[-1].split("Then check again: ")[1])
    seen = []
    monkeypatch.setitem(cdc_actions.ACTIONS, "check", lambda settings, args: seen.append((args.tables, args.publication)))
    main.main(["cdc", "--url", "postgresql://me@db/x", *command[2:]])
    assert command[0] == "pg2lake" and seen == [(tables, publication)]
    if "--" in command and publication:                       # Python 3.9 and others don't read the tables in the other order
        assert command.index(f"--publication={publication}") < command.index("check")


@pytest.mark.parametrize("chosen, expected", [(["a"], 1), (["a", "b"], 2)])
def test_the_page_shows_warnings(cdc, monkeypatch, tmp_path, chosen, expected):
    """Those of the server always, those of a table only when it is chosen."""
    from streamlit.testing.v1 import AppTest

    monkeypatch.setattr("pg2lake.ui.views.replication_setup._explain_whole_rows", lambda settings, tables: None)

    script = f"""
from pg2lake.connection.config import make_settings
from pg2lake.ui.views import replication_setup
settings = make_settings("postgresql://me@127.0.0.1:1/x", home={str(tmp_path)!r})
replication_setup._tables(settings, ["a", "b"], {{"tables": {chosen}}})
"""
    at = AppTest.from_string(script, default_timeout=60).run()
    assert not at.exception and len(at.warning) == expected
    assert at.warning[0].value == "**log retention:** the log is kept for 3 days"
