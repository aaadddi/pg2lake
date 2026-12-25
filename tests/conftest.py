"""Fixtures shared by the tests of the interface."""

import pytest


@pytest.fixture
def press(monkeypatch):
    """Press the button in one row of a table: press(at, row). AppTest can't click inside tables, so the helper that
    reads the click reports it, once."""
    from pg2lake import app_change_list, app_changes, app_home, app_snapshots, app_tables, app_utils

    real, waiting = app_utils.table_with_button, []

    def table_with_button(rows, label, key):
        """The real table, with the click that is waiting."""
        clicked = real(rows, label, key)
        return waiting.pop() if waiting else clicked

    for module in (app_utils, app_changes, app_change_list, app_home, app_snapshots, app_tables):
        monkeypatch.setattr(module, "table_with_button", table_with_button)

    def press_row(at, row=0):
        """Click and run the page."""
        waiting.append(row)
        at.run()
        assert not at.exception and not waiting, at.exception

    return press_row
