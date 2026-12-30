"""The Snapshots page: every capture of the database, when it was taken, what changed, and its data."""

from typing import Callable

import pandas as pd
import streamlit as st

from ...cdc import CDC, history, state, versions
from ...cdc.history import Snapshot
from ...connection.config import Settings
from ...copies import lakehouse
from ...formatting import counted, exact_time, local_time, plain, time_ago
from ...sources import LABELS, logs
from ..parts.copied_again import copied_again
from ..parts.replication_picker import choose
from ..parts.s3_login import show_s3_error
from ..parts.utils import PAGE_VIEW_KEY, figures, page_buttons, show_error, table_with_button

KINDS = {history.FIRST: "First", history.SCHEDULED: "Scheduled", history.MANUAL: "Manual"}
SHOWN = 500
PER_PAGE = 20
PAGE_KEY = "snapshots_page"


def render(settings: Settings, open_replication: Callable[[], None], open_changes: Callable[[int], None]) -> None:
    """The page. The callables open other pages: Replication, and Changes for one snapshot."""
    title, action = st.columns([5, 3], vertical_alignment="bottom")
    title.title("Snapshots")
    settings = choose(settings)
    pipeline = state.load(settings.warehouse)
    replicating = pipeline is not None and pipeline.state == "replicating"
    if replicating:
        with action.popover("Take snapshot", type="primary", width="stretch"):
            _manual_snapshot_form(settings)
    if message := st.session_state.pop("snapshot_message", None):
        st.success(message)

    snapshots = history.snapshots(settings.warehouse, SHOWN)
    if not snapshots:
        st.info("There are no snapshots yet. Set up replication to take the first one.")
        if st.button("Set up replication", type="primary"):
            open_replication()
        return
    opened = next((s for s in snapshots if s.id == st.session_state.get(PAGE_VIEW_KEY)), None)
    if opened:
        st.button("All snapshots", icon=":material/arrow_back:", on_click=_open, args=(None,))
        _snapshot_details(settings, opened, open_changes)
    else:
        _summary(snapshots)


def _open(snapshot_id: int | None) -> None:
    """Show one snapshot; None goes back to the list."""
    st.session_state[PAGE_VIEW_KEY] = snapshot_id


def _manual_snapshot_form(settings: Settings) -> None:
    """Name and take a manual snapshot."""
    with st.form("manual_snapshot", border=False):
        name = st.text_input("Name (optional)", placeholder="e.g. before the price change")
        if not st.form_submit_button("Take snapshot", type="primary"):
            return
    try:
        with st.spinner(f"Reading {LABELS[settings.kind]}'s log…"):
            snapshot = CDC(settings).snapshot(name)
    except Exception as error:
        show_error(error, settings)
        return
    st.session_state.snapshot_message = (f"Snapshot #{snapshot.id} taken at {local_time(snapshot.captured_at)}, "
                                         f"with {counted(snapshot.changes, 'new change')}")
    st.rerun()


def _summary(snapshots: list[Snapshot]) -> None:
    """How many there are and how recent, then the list."""
    figures({"Snapshots": f"{len(snapshots):,}" + ("+" if len(snapshots) == SHOWN else ""),
             "Last one": time_ago(snapshots[0].captured_at), "Kept": f"{sum(s.keep for s in snapshots):,}"},
            {"Kept": "Manual snapshots. Their data can be opened until you delete them."})
    page = st.session_state.setdefault(PAGE_KEY, 0)
    shown = snapshots[page * PER_PAGE:(page + 1) * PER_PAGE]
    with_copies = bool(copied_again(shown))
    clicked = table_with_button([_table_row(s, with_copies) for s in shown], "Details", key="snapshot_list")
    if clicked is not None:
        _open(shown[clicked].id)
        st.rerun()
    page_buttons(PAGE_KEY, more=len(snapshots) > (page + 1) * PER_PAGE)


def _table_row(snapshot: Snapshot, with_copies: bool) -> dict:
    """One snapshot as a table row. `with_copies`: also the tables that were copied again, because some of the list have any."""
    return {"#": snapshot.id, "name": snapshot.name or "—", "type": KINDS[snapshot.kind],
            "taken at": local_time(snapshot.captured_at), "changes": snapshot.changes,
            **({"copied again": ", ".join(copied_again([snapshot])) or "—"} if with_copies else {})}


def _data_state(settings: Settings, snapshot: Snapshot) -> str:
    """Can the data still be opened?"""
    if snapshot.status == history.RUNNING:
        return "in progress"
    if any(t.moved for t in snapshot.tables.values()):
        return "data not moved"
    if set(snapshot.tables) & set(lakehouse.in_s3(settings)):         # S3 isn't asked before the data is opened
        return "data in S3"
    if any(t.version is not None and t.version not in versions.available(settings, name)
           for name, t in snapshot.tables.items()):
        return "data expired"
    return "data kept until you delete it" if snapshot.keep else "data available"


def _snapshot_details(settings: Settings, snapshot: Snapshot, open_changes: Callable[[int], None]) -> None:
    """One snapshot: what it captured, and buttons for its changes, its data and the technical details."""
    st.subheader(f"#{snapshot.id}" + (f" {plain(snapshot.name)}" if snapshot.name else ""))
    st.caption(f"{KINDS[snapshot.kind]} · {local_time(snapshot.captured_at)} · {_data_state(settings, snapshot)}")
    if snapshot.status == history.INTERRUPTED:
        st.caption("This capture was cut short. What it had applied is listed here; the rest is in the next snapshot.")
    tables = snapshot.tables.values()
    figures({"Rows": f"{sum(t.rows for t in tables):,}", "Inserted": f"{sum(t.inserts for t in tables):,}",
             "Updated": f"{sum(t.updates for t in tables):,}", "Deleted": f"{sum(t.deletes for t in tables):,}"})

    if again := copied_again([snapshot]):
        st.caption(f"Copied again as a whole: {plain(', '.join(again))}. {LABELS[settings.kind]} may have changed rows there without "
                   "logging it, so there can be more differences than the changes listed.")

    see_changes, delete, _ = st.columns([1, 1, 1])
    if see_changes.button("See its changes", disabled=not snapshot.changes, width="stretch"):
        open_changes(snapshot.id)
    if snapshot.keep:
        with delete.popover("Delete", width="stretch"):
            _delete_form(settings, snapshot)
    if st.toggle("Show the data at that moment", key=f"snapshot_data_{snapshot.id}"):
        try:
            _snapshot_data(settings, snapshot)
        except Exception as error:
            show_s3_error(error, settings, "snapshot_s3_login")
    with st.expander("Technical details"):
        _technical_details(settings, snapshot)


def _technical_details(settings: Settings, snapshot: Snapshot) -> None:
    """Exact time, position in the log, and the numbers per table."""
    source = LABELS[settings.kind]
    st.markdown(f"**Taken at:** {exact_time(snapshot.captured_at)}, by {source}'s clock  \n"
                f"**Position in {source}'s log:** `{logs.of(settings).position_text(snapshot.position)}`. "
                "Everything committed before it is included.  \n"
                f"**Took:** {snapshot.seconds:.1f} s for {counted(snapshot.transactions, 'transaction')}")
    st.dataframe(pd.DataFrame([{
        "table": name, "rows": t.rows, "inserted": t.inserts, "updated": t.updates, "deleted": t.deletes,
        "emptied": t.truncates} for name, t in snapshot.tables.items()]), hide_index=True, width="stretch")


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
    if not snapshot.tables:
        return
    name = st.selectbox("Table", list(snapshot.tables), key="snapshot_table")
    version = snapshot.tables[name].version
    if version is None:
        st.caption("The table was empty.")
    elif what := snapshot.tables[name].moved:
        st.caption(("Its rows were deleted with the old folder" if what == history.DELETED else
                    "Its rows stayed in the old folder") + " when the replication moved. Its changes are still in the log.")
    elif version not in versions.available(settings, name):
        st.caption("This version has expired, so its rows can't be opened. Its changes are still in the log. To keep "
                   "past data longer, change the settings on the Replication page, or take manual snapshots.")
    else:
        st.dataframe(versions.read(settings, name, version), hide_index=True, width="stretch")
        st.caption(f"First 100 of {snapshot.tables[name].rows:,} rows.")
