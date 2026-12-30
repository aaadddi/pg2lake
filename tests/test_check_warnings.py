"""A requirement that is met can still have a warning (changes.Check.warning): the command line and the page show it."""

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
