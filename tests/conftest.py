"""Fixtures shared by the tests of the interface, and a settings file of their own."""

import os
import tempfile
from pathlib import Path

import pytest

# The tests must never pick up the pg2lake.toml of whoever runs them: it points at a real database.
_NO_SETTINGS = Path(tempfile.mkdtemp(prefix="pg2lake-tests-")) / "empty.toml"
_NO_SETTINGS.touch()
os.environ["PG2LAKE_CONFIG"] = str(_NO_SETTINGS)
os.environ.pop("PG2LAKE_PASSWORD", None)


@pytest.fixture
def press(monkeypatch):
    """Press the button in one row of a table: press(at, row). AppTest can't click inside tables, so the helper that
    reads the click reports it, once."""
    from pg2lake.ui.parts import utils
    from pg2lake.ui.views import change_list, changes, history, home, replication, snapshots, tables, verify

    real, waiting = utils.table_with_button, []

    def table_with_button(rows, label, key):
        """The real table, with the click that is waiting."""
        clicked = real(rows, label, key)
        return waiting.pop() if waiting else clicked

    for module in (utils, changes, verify, change_list, history, home, replication, snapshots, tables):
        monkeypatch.setattr(module, "table_with_button", table_with_button)

    def press_row(at, row=0):
        """Click and run the page."""
        waiting.append(row)
        at.run()
        assert not at.exception and not waiting, at.exception

    return press_row


def pytest_sessionfinish(session):
    """With PG2LAKE_TEST_NO_SKIPS, a skipped test is a failure: every server is supposed to be there."""
    reporter = session.config.pluginmanager.get_plugin("terminalreporter")
    if os.environ.get("PG2LAKE_TEST_NO_SKIPS") and reporter and reporter.stats.get("skipped"):
        session.exitstatus = pytest.ExitCode.TESTS_FAILED


def pytest_terminal_summary(terminalreporter):
    """Say why such a run fails."""
    if os.environ.get("PG2LAKE_TEST_NO_SKIPS") and (skipped := terminalreporter.stats.get("skipped")):
        terminalreporter.write_line(f"{len(skipped)} skipped, but PG2LAKE_TEST_NO_SKIPS is set: this run fails.", red=True)
