"""One change in a dialog: what is different and, folded away, the log entry that proves it."""

import json
from typing import Callable

import pandas as pd
import streamlit as st

from ...cdc import change_log, history
from ...cdc.change_log import Change
from ...connection.config import Settings
from ...formatting import exact_time, local_time
from ...sources import LABELS as SOURCES
from ...sources import logs
from ...sources.changes import UNCHANGED

LABELS = {"insert": "Inserted", "update": "Updated", "delete": "Deleted", "truncate": "Table emptied"}


def show(settings: Settings, change: Change, open_row: Callable[[Change], None]) -> None:
    """Open the dialog. `open_row` lists every change of the same row."""
    title = f"{LABELS[change.operation]}: {change.table}" + (f" {key_text(change.key)}" if change.key else "")
    st.dialog(title, width="large")(_contents)(settings, change, open_row)


def key_text(key: dict | None) -> str:
    """A primary key for display: 42, or a=1, b=2 for a composite one."""
    if not key:
        return ""
    if len(key) == 1:
        return str(next(iter(key.values())))
    return ", ".join(f"{column}={value}" for column, value in key.items())


def value_text(value) -> str:
    """One value for display."""
    if value is None:
        return "NULL"
    if value is UNCHANGED:
        return "(not sent: large value, unchanged)"
    return value


def _contents(settings: Settings, change: Change, open_row: Callable[[Change], None]) -> None:
    """When it happened, the values, and what can be opened from here."""
    st.caption(f"Committed at {local_time(change.committed_at)}, captured in snapshot #{change.snapshot_id}")
    _values(change)
    if change.key and st.button("History of this row"):       # without a key, a row can't be followed
        open_row(change)
        st.rerun()
    with st.expander(f"Proof from {SOURCES[settings.kind]}'s log"):
        _log_entry(settings, change)


def _values(change: Change) -> None:
    """For an update, the columns that changed; for a new or removed row, its values."""
    if change.operation == "truncate":
        st.write("All rows were removed.")
        return
    if unknown := change.before is None and change.operation != "insert":
        st.write("The copy didn't have this row, so its values before the change aren't known from there. The log entry below shows "
                 "what was sent.")
    if change.operation != "update" or unknown:
        row = change.after if unknown or change.operation == "insert" else change.before
        if not row:
            return
        st.dataframe(pd.DataFrame([{"column": c, "value": value_text(v)} for c, v in row.items()]), hide_index=True,
                     width="stretch")
        return
    columns = change.changed_columns
    if not columns:
        st.write("The row was saved again with the same values.")
    if st.toggle("Show unchanged columns too"):
        columns = list(change.after)
    if columns:
        st.dataframe(pd.DataFrame([{"column": c, "before": value_text(change.before[c]),
                                    "after": value_text(change.after[c])} for c in columns]),
                     hide_index=True, width="stretch")


def _log_entry(settings: Settings, change: Change) -> None:
    """The evidence: the source's times and positions, and its original message."""
    snapshot = history.snapshot(settings.warehouse, change.snapshot_id)
    source, position_text, texts = SOURCES[settings.kind], logs.of(settings).position_text, logs.of(settings).TEXTS
    captured = exact_time(snapshot.captured_at) if snapshot else "its record has expired"
    st.dataframe(pd.DataFrame([
        (f"Committed at ({source}'s clock)", exact_time(change.committed_at)),
        *([("Transaction", str(change.transaction_id))] if change.transaction_id else []),
        ("Change number in the transaction", str(change.number)),
        ("Position in the log", position_text(change.lsn)),
        ("Position of the commit", position_text(change.commit_lsn)),
        (f"Captured in snapshot #{change.snapshot_id}", captured),
    ], columns=["", "value"]), hide_index=True, width="stretch")

    sent = change_log.explain_message(change, settings.kind)
    if sent["message"]:
        st.markdown(f"**What {source} sent: {sent['message']}**")
        st.caption("Decoded just now from the original message, which is stored byte for byte. " + (
            "" if change.operation == "truncate" else texts.sends if change.key else texts.sends_rows))
    else:
        st.caption("This change was captured before pg2lake saved what is needed to decode its message again, so only the bytes can be shown.")
    versions = {name: sent[name] for name in ("old", "new") if sent[name]}
    if versions:
        columns = list(next(iter(versions.values())))
        st.dataframe(pd.DataFrame([{"column": c, **{name: value_text(v[c]) for name, v in versions.items()}}
                                   for c in columns]), hide_index=True, width="stretch")
    st.caption("Original message (hexadecimal)")
    st.code(change.raw_message.hex(" "), language=None, wrap_lines=True)
    st.download_button("Download this log entry", _as_json(settings, change), file_name=f"{change.table}-{position_text(change.lsn)}.json"
                       .replace("/", "-"), mime="application/json", on_click="ignore")


def _as_json(settings: Settings, change: Change) -> str:
    """The whole log entry as JSON, to keep or hand on."""
    position_text = logs.of(settings).position_text
    return json.dumps({
        "table": change.table, "operation": change.operation, "key": change.key, "old_key": change.old_key,
        "before": change.before, "after": change.after, "committed_at": change.committed_at.isoformat(),
        "transaction_id": change.transaction_id or None, "number_in_transaction": change.number,
        "lsn": position_text(change.lsn), "commit_lsn": position_text(change.commit_lsn), "snapshot": change.snapshot_id,
        "original_message_hex": change.raw_message.hex(),
        "table_description_hex": (change.description or b"").hex(),
    }, indent=2, ensure_ascii=False)
