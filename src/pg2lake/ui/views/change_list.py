"""The list of single changes, opened from the summary on the Changes page or from a snapshot."""

import streamlit as st

from ...cdc import change_log, history
from ...cdc.change_log import Change
from ...connection.config import Settings
from ...formatting import PERIODS, local_time, period_start, plain, shorten
from ..parts.utils import page_buttons, table_with_button
from . import change_details
from .change_details import LABELS, key_text

ALL_TABLES = "All tables"
PER_PAGE = 20
PAGE_KEY = "changes_page"
# The filters' widget keys and what they are when nothing is filtered.
NO_FILTERS = {"changes_table": ALL_TABLES, "changes_operations": [], "changes_snapshot": None, "changes_key": "",
              "changes_period": "All"}


def set_filters(**filters) -> None:
    """Choose what the list shows. Must run before the list is drawn: Streamlit refuses to change a widget after that."""
    st.session_state.update({**NO_FILTERS, **filters, PAGE_KEY: 0})


def render(settings: Settings, tables: list[str], open_row) -> None:
    """The filters, one page of changes, and the change whose button was pressed."""
    page = st.session_state.setdefault(PAGE_KEY, 0)
    heading, filters = st.columns([3, 1], vertical_alignment="bottom")
    with filters.popover("Filter", icon=":material/filter_list:", width="stretch"):
        changes = _filtered_changes(settings, tables, (page + 1) * PER_PAGE + 1)
    heading.subheader(plain(_heading()))
    shown = changes[page * PER_PAGE:(page + 1) * PER_PAGE]
    if not shown:
        st.info("No changes match these filters.")
        return
    clicked = table_with_button(_table_rows(shown), "Details", key="change_list")
    if clicked is not None:
        change_details.show(settings, shown[clicked], open_row)
    page_buttons(PAGE_KEY, more=len(changes) > (page + 1) * PER_PAGE)


def _heading() -> str:
    """What the list is limited to."""
    state = st.session_state
    parts = [state.changes_table]
    if state.changes_key:
        parts.append(f"row {state.changes_key}")
    if state.changes_snapshot is not None:
        parts.append(f"snapshot #{state.changes_snapshot}")
    if state.changes_operations:
        parts.append(", ".join(LABELS[o].lower() for o in state.changes_operations))
    if state.changes_period != "All":
        parts.append(state.changes_period.lower())
    return " · ".join(parts)


def _filtered_changes(settings: Settings, tables: list[str], limit: int) -> list[Change]:
    """The filters, and the newest changes that pass them."""
    snapshots = {s.id: s for s in history.snapshots(settings.warehouse, 500) if s.changes}
    if st.session_state.changes_snapshot not in (None, *snapshots):
        st.session_state.changes_snapshot = None         # it was deleted or has expired
    if st.session_state.changes_table not in (ALL_TABLES, *tables):
        st.session_state.changes_table = ALL_TABLES

    table = st.selectbox("Table", [ALL_TABLES, *tables], key="changes_table", on_change=_first_page)
    operations = st.multiselect("Kind", list(LABELS), format_func=LABELS.get, key="changes_operations",
                                placeholder="All", on_change=_first_page)
    period = st.selectbox("Period", list(PERIODS), key="changes_period", on_change=_first_page)
    snapshot_id = st.selectbox(
        "Snapshot", [None, *snapshots], key="changes_snapshot", on_change=_first_page,
        format_func=lambda i: "All" if i is None else f"#{i}, {local_time(snapshots[i].captured_at)}")
    key = st.text_input("Row", key="changes_key", placeholder="e.g. 42", on_change=_first_page,
                        help="The primary key value of a row, to see its whole history. In a table without a "
                             "primary key, it finds rows with this value in any column.")

    wanted = tables if table == ALL_TABLES else [table]
    found = [change for name in wanted for change in change_log.read(
        settings, name, snapshot_id, operations, key.strip() or None, limit, period_start(period))]
    found.sort(key=lambda change: (change.commit_lsn, change.number), reverse=True)
    return found[:limit]


def _first_page() -> None:
    """Go back to the newest changes when a filter is changed."""
    st.session_state[PAGE_KEY] = 0


def _table_rows(changes: list[Change]) -> list[dict]:
    """The changes as table rows. The table's name is left out if the list is about one table, and the key if there
    is none."""
    rows = []
    for change in changes:
        row = {"committed at": local_time(change.committed_at), "change": LABELS[change.operation]}
        if st.session_state.changes_table == ALL_TABLES:
            row["table"] = change.table
        if any(c.key for c in changes):
            row["row"] = key_text(change.key)
        unknown = change.operation == "update" and change.before is None
        row["columns changed"] = "not known" if unknown else shorten(", ".join(change.changed_columns)) or "—"
        rows.append(row)
    return rows
