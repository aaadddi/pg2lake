"""The History page: what changed in the source database, newest first, one list per day.

It shows the changes replication has captured from the database's log. The Changes page summarises the same log, and
opens the same details.
"""

from datetime import datetime, timedelta

import streamlit as st

from ...cdc import change_log, history, state
from ...cdc.change_log import Change
from ...connection.config import Settings
from ...formatting import PERIODS, local_time, period_start, shorten, time_ago
from ..parts import copied_again
from ..parts.replication_picker import choose
from ..parts.utils import figures, page_buttons, table_with_button
from . import change_details
from .change_details import LABELS, key_text, value_text

ALL_TABLES, CUSTOM = "All tables", "Custom"
PER_PAGE = 50
PAGE_KEY = "history_page"
ROW_REQUEST = "history_row_request"         # (table, key) to follow, set by a change's details


def render(settings: Settings, open_replication) -> None:
    """The filters, the totals for them, and the changes."""
    st.title("History")
    settings = choose(settings)
    files = history.change_files(settings.warehouse)
    if not files:
        copied_again.note(settings)
        _nothing_yet(settings, open_replication)
        return
    newest = history.snapshots(settings.warehouse, 1)
    st.caption("Changes in the replicated tables, from the database's own log" + (
        f". Last captured {time_ago(newest[0].captured_at)}: later changes appear after the next snapshot." if newest else "."))
    copied_again.note(settings)
    if request := st.session_state.pop(ROW_REQUEST, None):
        st.session_state.update(history_table=request[0], history_key=request[1], history_period="All",
                                history_kinds=[], **{PAGE_KEY: 0})
    tables = sorted({f.table for f in files})
    chosen, kinds, key, since, until = _filters(tables)
    if since is not None and until is not None and since >= until:
        st.warning("The time frame ends before it starts.")
        return

    if not key:                              # counting is by table and kind only
        counts = [c for c in change_log.count_by_minute(settings, since, until) if c[0] in chosen]
        totals = {kind: sum(c[3] for c in counts if c[1] == kind) for kind in LABELS}
        figures({LABELS[k]: f"{n:,}" for k, n in totals.items() if (k in kinds if kinds else k != "truncate" or n)})

    page = st.session_state.setdefault(PAGE_KEY, 0)
    wanted = (page + 1) * PER_PAGE + 1
    found = [change for table in chosen for change in change_log.read(
        settings, table, operations=kinds, key=key or None, limit=wanted, since=since, until=until)]
    found.sort(key=lambda change: (change.commit_lsn, change.number), reverse=True)
    shown = found[page * PER_PAGE:(page + 1) * PER_PAGE]
    if not shown:
        st.info("No changes match these filters.")
        return
    _days(settings, shown, one_table=len(chosen) == 1)
    page_buttons(PAGE_KEY, more=len(found) > (page + 1) * PER_PAGE)


def _nothing_yet(settings: Settings, open_replication) -> None:
    """Why there is no history, and what to do about it."""
    if state.load(settings.warehouse) if (settings.warehouse / "pg2lake.db").exists() else None:
        st.info("No changes have been logged since replication was set up. They appear here after the next snapshot.")
        return
    st.info("The history comes from the database's log, which pg2lake reads once a table is replicated. It starts at that "
            "moment: earlier changes can't be shown.")
    if st.button("Set up replication", type="primary"):
        open_replication()


def _filters(tables: list[str]) -> tuple[list[str], list[str], str, float | None, float | None]:
    """Time frame, kinds, table and row. Returns (tables, kinds, key, from, to); times in seconds since 1970."""
    if st.session_state.get("history_table") not in (None, ALL_TABLES, *tables):
        st.session_state.history_table = ALL_TABLES
    period = st.segmented_control("Time frame", [*PERIODS, CUSTOM], default="All", required=True, key="history_period",
                                  on_change=_first_page)
    since = until = None
    if period == CUSTOM:
        now = datetime.now().replace(second=0, microsecond=0)
        left, right = st.columns(2)
        since = left.datetime_input("From", now - timedelta(days=1), key="history_from", on_change=_first_page).timestamp()
        until = right.datetime_input("To", now + timedelta(minutes=1), key="history_to", on_change=_first_page).timestamp()
    else:
        since = period_start(period)
    kinds = st.pills("Type of change", list(LABELS), format_func=LABELS.get, selection_mode="multi", key="history_kinds",
                     help="All types if none is chosen.", on_change=_first_page)
    left, right = st.columns(2)
    table = left.selectbox("Table", [ALL_TABLES, *tables], key="history_table", on_change=_first_page)
    key = right.text_input("Row", key="history_key", placeholder="e.g. 42", on_change=_first_page,
                           help="The primary key of a row, to follow only that one. In a table without a primary key, "
                                "it finds rows with this value in any column.").strip()
    return tables if table == ALL_TABLES else [table], kinds, key, since, until


def _first_page() -> None:
    """Go back to the newest changes when a filter is changed."""
    st.session_state[PAGE_KEY] = 0


def _days(settings: Settings, changes: list[Change], one_table: bool) -> None:
    """One table per day, in this computer's time zone."""
    days: dict = {}
    for change in changes:
        days.setdefault(change.committed_at.astimezone().date(), []).append(change)
    for day, of_day in days.items():
        st.subheader(f"{day:%A}, {day.day} {day:%B %Y}")
        rows = [{"time": local_time(c.committed_at).split()[1], "change": LABELS[c.operation],
                 **({} if one_table else {"table": c.table}), "row": key_text(c.key) or "—", "what changed": _summary(c)}
                for c in of_day]
        clicked = table_with_button(rows, "Details", key=f"history_{day}")
        if clicked is not None:
            change_details.show(settings, of_day[clicked], _follow)


def _summary(change: Change) -> str:
    """The change in one line: "status: new → paid", or the first values of a new or removed row."""
    if change.operation == "truncate":
        return "all rows removed"
    if change.before is None and change.operation != "insert":
        now = ", ".join(f"{c}: {shorten(value_text(v), 30)}" for c, v in (change.after or {}).items() if c not in (change.key or {}))
        return shorten("earlier values not known" + (f", now {now}" if now else ""), 160)
    if change.operation == "update":
        parts = [f"{c}: {shorten(value_text(change.before[c]), 30)} → {shorten(value_text(change.after[c]), 30)}"
                 for c in change.changed_columns]
        return shorten(", ".join(parts), 160) or "saved again with the same values"
    row = change.after if change.operation == "insert" else change.before
    return shorten(", ".join(f"{c}: {shorten(value_text(v), 30)}" for c, v in (row or {}).items() if c not in (change.key or {})), 160)


def _follow(change: Change) -> None:
    """Show every change of one row."""
    st.session_state[ROW_REQUEST] = (change.table, str(next(iter(change.key.values()))))
