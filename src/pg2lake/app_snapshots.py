"""The Snapshots page: every capture of the database, when it was taken, what changed, and its data."""

from typing import Callable

import pandas as pd
import streamlit as st

from .app_utils import show_error
from .cdc import CDC, history, state, versions
from .cdc.history import Snapshot
from .cdc.pgoutput import lsn_to_str
from .config import Settings
from .formatting import counted, exact_time, local_time

KINDS = {history.FIRST: "First", history.SCHEDULED: "Scheduled", history.MANUAL: "Manual"}
SHOWN = 500


def render(settings: Settings, open_replication: Callable[[], None], open_changes: Callable[[int], None]) -> None:
    """The page. The callables open other pages: Replication, and Changes for one snapshot."""
    title, action = st.columns([3, 1], vertical_alignment="bottom")
    title.title("Snapshots")
    pipeline = state.load(settings.warehouse)
    replicating = pipeline is not None and pipeline.state == "replicating"
    if replicating:
        with action.popover("Take a snapshot now", type="primary", width="stretch"):
            _manual_snapshot_form(settings)
    st.caption("Each snapshot is all replicated tables at one moment. Scheduled ones are listed when something changed; "
               "manual ones always, and their data is kept until you delete them.")
    if message := st.session_state.pop("snapshot_message", None):
        st.success(message)

    snapshots = history.snapshots(settings.warehouse, SHOWN)
    if not snapshots:
        st.info("There are no snapshots yet. Set up replication to take the first one.")
        if st.button("Set up replication", type="primary"):
            open_replication()
        return
    selected = _snapshot_list(settings, snapshots)
    _snapshot_details(settings, selected, open_changes)


def _manual_snapshot_form(settings: Settings) -> None:
    """Name and take a manual snapshot."""
    with st.form("manual_snapshot", border=False):
        name = st.text_input("Name (optional)", placeholder="e.g. before the price change")
        if not st.form_submit_button("Take snapshot", type="primary"):
            return
    try:
        with st.spinner("Reading Postgres's log…"):
            snapshot = CDC(settings).snapshot(name)
    except Exception as error:
        show_error(error, settings)
        return
    st.session_state.snapshot_message = (f"Snapshot #{snapshot.id} taken at {local_time(snapshot.captured_at)}, "
                                         f"with {counted(snapshot.changes, 'new change')}")
    st.rerun()


def _snapshot_list(settings: Settings, snapshots: list[Snapshot]) -> Snapshot:
    """The history. Returns the snapshot that was clicked, or the newest."""
    openable = _openable_versions(settings, snapshots)
    rows = [{
        "#": s.id, "taken at": local_time(s.captured_at), "type": KINDS[s.kind], "name": s.name,
        "inserted": sum(t.inserts for t in s.tables.values()), "updated": sum(t.updates for t in s.tables.values()),
        "deleted": sum(t.deletes for t in s.tables.values()), "data": _data_state(s, openable),
    } for s in snapshots]
    picked = st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch", on_select="rerun",
                          selection_mode="single-cell", key="snapshot_list")
    if len(snapshots) == SHOWN:
        st.caption(f"The newest {SHOWN} are shown.")
    cells = picked.selection.cells
    return snapshots[cells[0][0]] if cells and cells[0][0] < len(snapshots) else snapshots[0]


def _openable_versions(settings: Settings, snapshots: list[Snapshot]) -> dict[str, set[int]]:
    """Per table, the versions whose data still exists."""
    tables = {name for s in snapshots for name in s.tables}
    return {name: versions.available(settings, name) for name in tables}


def _data_state(snapshot: Snapshot, openable: dict[str, set[int]]) -> str:
    """Can the data still be opened? In a word or two, for the list."""
    if snapshot.status == history.RUNNING:
        return "in progress"
    if any(t.version is not None and t.version not in openable[name] for name, t in snapshot.tables.items()):
        return "expired"
    return "kept" if snapshot.keep else "available"


def _snapshot_details(settings: Settings, snapshot: Snapshot, open_changes: Callable[[int], None]) -> None:
    """One snapshot: exact time and position, tables, its changes and its data."""
    st.subheader(f"Snapshot #{snapshot.id}" + (f": {snapshot.name}" if snapshot.name else ""))
    st.markdown(f"**Taken at:** {exact_time(snapshot.captured_at)}, by Postgres's clock  \n"
                f"**Position in Postgres's log:** `{lsn_to_str(snapshot.position)}`. "
                "Everything committed before it is included.  \n"
                f"**Took:** {snapshot.seconds:.1f} s for {counted(snapshot.transactions, 'transaction')}")
    if snapshot.status == history.INTERRUPTED:
        st.caption("This capture was cut short. What it had applied is listed here; the rest is in the next snapshot.")

    st.dataframe(pd.DataFrame([{
        "table": name, "rows": t.rows, "inserted": t.inserts, "updated": t.updates, "deleted": t.deletes,
        "emptied": t.truncates} for name, t in snapshot.tables.items()]), hide_index=True, width="stretch")

    see_changes, delete, _ = st.columns([1, 1, 2])
    if see_changes.button("See its changes", disabled=not snapshot.changes, width="stretch"):
        open_changes(snapshot.id)
    if snapshot.keep:
        with delete.popover("Delete", width="stretch"):
            _delete_form(settings, snapshot)
    _snapshot_data(settings, snapshot)


def _delete_form(settings: Settings, snapshot: Snapshot) -> None:
    """Confirm deleting a manual snapshot."""
    st.write(f"Delete snapshot #{snapshot.id}? Its data can't be opened any more. The log of its changes stays.")
    if st.button("Delete snapshot"):
        try:
            CDC(settings).delete_snapshot(snapshot.id)
        except Exception as error:
            show_error(error, settings)
            return
        st.session_state.snapshot_message = f"Deleted snapshot #{snapshot.id}"
        st.rerun()


def _snapshot_data(settings: Settings, snapshot: Snapshot) -> None:
    """The first rows of a table as it was in the snapshot."""
    st.markdown("**The data at that moment**")
    if not snapshot.tables:
        return
    name = st.selectbox("Table", list(snapshot.tables), key="snapshot_table")
    version = snapshot.tables[name].version
    if version is None:
        st.caption("The table was empty.")
    elif version not in versions.available(settings, name):
        st.caption("This version has expired, so its rows can't be opened. Its changes are still in the log. To keep "
                   "past data longer, change the settings on the Replication page, or take manual snapshots.")
    else:
        st.dataframe(versions.read(settings, name, version), hide_index=True, width="stretch")
        st.caption(f"First 100 of {snapshot.tables[name].rows:,} rows.")
