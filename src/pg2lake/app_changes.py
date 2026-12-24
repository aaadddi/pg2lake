"""The Changes page: every captured insert, update and delete, and the log entry that proves it."""

import json

import pandas as pd
import streamlit as st

from .cdc import change_log, history
from .cdc.change_log import Change
from .cdc.pgoutput import UNCHANGED, lsn_to_str
from .config import Settings
from .formatting import exact_time, local_time, shorten

ALL_TABLES = "All tables"
LABELS = {"insert": "Inserted", "update": "Updated", "delete": "Deleted", "truncate": "Table emptied"}
SUMMARY_LENGTH = 140


def render(settings: Settings) -> None:
    """The page: filters, the list of changes, and the one that was clicked."""
    st.title("Changes")
    st.caption("Every change read from Postgres's log, newest first. Click one to see what changed and its log entry.")
    tables = sorted({f.table for f in history.change_files(settings.warehouse)})
    if not tables:
        st.info("No changes have been captured yet. They appear here after a snapshot finds some.")
        return
    changes = _filtered_changes(settings, tables)
    if not changes:
        st.info("No changes match these filters.")
        return
    selected = _change_list(changes)
    _change_details(settings, selected)


def show_snapshot(snapshot_id: int) -> None:
    """Set the filters to one snapshot's changes. Call it before opening the page."""
    st.session_state.changes_snapshot = snapshot_id
    st.session_state.changes_table = ALL_TABLES
    st.session_state.changes_operations = []
    st.session_state.changes_key = ""


def _show_row(change: Change) -> None:
    """Set the filters to every change of one row."""
    st.session_state.changes_snapshot = None
    st.session_state.changes_table = change.table
    st.session_state.changes_operations = []
    st.session_state.changes_key = next(iter(change.key.values()))


def _filtered_changes(settings: Settings, tables: list[str]) -> list[Change]:
    """The filters, and the changes that pass them."""
    snapshots = {s.id: s for s in history.snapshots(settings.warehouse, 500) if s.changes}
    if st.session_state.get("changes_snapshot") not in (None, *snapshots):
        st.session_state.changes_snapshot = None         # it was deleted or has expired
    if st.session_state.get("changes_table") not in (None, ALL_TABLES, *tables):
        st.session_state.changes_table = ALL_TABLES

    first, second, third, fourth, fifth = st.columns([2, 2, 3, 2, 1])
    table = first.selectbox("Table", [ALL_TABLES, *tables], key="changes_table")
    operations = second.multiselect("Kind", list(LABELS), format_func=LABELS.get, key="changes_operations",
                                    placeholder="All")
    snapshot_id = third.selectbox(
        "Snapshot", [None, *snapshots], key="changes_snapshot",
        format_func=lambda i: "All" if i is None else f"#{i}, {local_time(snapshots[i].captured_at)}")
    key = fourth.text_input("Row", key="changes_key", placeholder="e.g. 42",
                            help="The primary key value of a row, to see its whole history. In a table without a "
                                 "primary key, it finds rows with this value in any column.")
    limit = fifth.selectbox("Show", [100, 500, 2000], key="changes_limit")

    wanted = tables if table == ALL_TABLES else [table]
    found = [change for name in wanted
             for change in change_log.read(settings, name, snapshot_id, operations, key.strip() or None, limit)]
    found.sort(key=lambda change: (change.commit_lsn, change.number), reverse=True)
    return found[:limit]


def _change_list(changes: list[Change]) -> Change:
    """The changes as a table. Returns the one that was clicked, or the newest."""
    picked = st.dataframe(pd.DataFrame([{
        "committed at": local_time(c.committed_at), "table": c.table, "change": LABELS[c.operation],
        "row": _row_text(c), "what changed": _summary(c), "snapshot": c.snapshot_id} for c in changes]),
        hide_index=True, width="stretch", on_select="rerun", selection_mode="single-cell", key="change_list")
    cells = picked.selection.cells
    return changes[cells[0][0]] if cells and cells[0][0] < len(changes) else changes[0]


def _key_text(key: dict | None) -> str:
    """A primary key for display: 42, or a=1, b=2 for a composite one."""
    if not key:
        return ""
    if len(key) == 1:
        return str(next(iter(key.values())))
    return ", ".join(f"{column}={value}" for column, value in key.items())


def _row_text(change: Change) -> str:
    """Which row a change is about: its key or, without a primary key, its first values."""
    if change.key:
        return _key_text(change.key)
    return shorten(", ".join(_value_text(value) for value in (change.after or change.before or {}).values()))


def _value_text(value) -> str:
    """One value for display."""
    if value is None:
        return "NULL"
    if value is UNCHANGED:
        return "(not sent: large value, unchanged)"
    return value


def _summary(change: Change) -> str:
    """What a change did, in one line."""
    if change.operation == "update":
        columns = change.changed_columns
        text = ("; ".join(f"{c}: {_value_text(change.before[c])} → {_value_text(change.after[c])}" for c in columns)
                or "saved again with the same values")
    else:
        text = {"insert": "new row", "delete": "row removed", "truncate": "all rows removed"}[change.operation]
    return shorten(text, SUMMARY_LENGTH)


def _change_details(settings: Settings, change: Change) -> None:
    """Before and after of one change, with the buttons for its log entry and its row's history."""
    row = f" {_row_text(change)}" if change.operation != "truncate" else ""
    st.subheader(f"{LABELS[change.operation]}: {change.table}{row}")
    st.caption(f"Committed at {local_time(change.committed_at)}, captured in snapshot #{change.snapshot_id}")
    if change.before or change.after:
        changed = set(change.changed_columns)
        st.dataframe(pd.DataFrame([{
            "column": column,
            "before": _value_text(change.before[column]) if change.before else "",
            "after": _value_text(change.after[column]) if change.after else "",
            "changed": "✓" if column in changed or change.operation != "update" else "",
        } for column in (change.after or change.before)]), hide_index=True, width="stretch")
    see_log, see_row, _ = st.columns([1, 1, 2])
    if see_log.button("See the log entry", type="primary", width="stretch"):
        _log_entry(settings, change)
    if change.key:                       # without one, a row can't be followed through its changes
        see_row.button("History of this row", on_click=_show_row, args=(change,), width="stretch")


@st.dialog("Log entry", width="large")
def _log_entry(settings: Settings, change: Change) -> None:
    """The evidence: Postgres's times and positions, and its original message."""
    snapshot = history.snapshot(settings.warehouse, change.snapshot_id)
    captured = exact_time(snapshot.captured_at) if snapshot else "its record has expired"
    st.dataframe(pd.DataFrame([
        ("Committed at (Postgres's clock)", exact_time(change.committed_at)),
        ("Transaction", str(change.transaction_id)),
        ("Change number in the transaction", str(change.number)),
        ("Position in the log", lsn_to_str(change.lsn)),
        ("Position of the commit", lsn_to_str(change.commit_lsn)),
        (f"Captured in snapshot #{change.snapshot_id}", captured),
    ], columns=["", "value"]), hide_index=True, width="stretch")

    sent = change_log.explain_message(change)
    st.markdown(f"**What Postgres sent: {sent['message']}**")
    st.caption("Decoded just now from the original message, which is stored byte for byte. " + (
        "Postgres sends the new values, and only the key of a deleted row. The old values shown in \"before\" come from "
        "the copy." if change.key else "This table is replicated without a primary key, so Postgres sends the complete "
        "old row as well."))
    versions = {name: sent[name] for name in ("old", "new") if sent[name]}
    if versions:
        columns = list(next(iter(versions.values())))
        st.dataframe(pd.DataFrame([{"column": c, **{name: _value_text(v[c]) for name, v in versions.items()}}
                                   for c in columns]), hide_index=True, width="stretch")
    with st.expander("Original message (hexadecimal)"):
        st.code(change.raw_message.hex(" "), language=None, wrap_lines=True)
    st.download_button("Download this log entry", _as_json(change), file_name=f"{change.table}-{lsn_to_str(change.lsn)}.json"
                       .replace("/", "-"), mime="application/json", on_click="ignore")


def _as_json(change: Change) -> str:
    """The whole log entry as JSON, to keep or hand on."""
    return json.dumps({
        "table": change.table, "operation": change.operation, "key": change.key, "old_key": change.old_key,
        "before": change.before, "after": change.after, "committed_at": change.committed_at.isoformat(),
        "transaction_id": change.transaction_id, "number_in_transaction": change.number,
        "lsn": lsn_to_str(change.lsn), "commit_lsn": lsn_to_str(change.commit_lsn), "snapshot": change.snapshot_id,
        "original_message_hex": change.raw_message.hex(),
    }, indent=2, ensure_ascii=False)
