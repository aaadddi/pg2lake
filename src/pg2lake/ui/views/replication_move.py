"""The part of a replication's page that moves it to another folder: choosing where, how far it is, and how it ended.

The move is a process of its own (cdc/background.py), so it goes on when the page is closed.
"""

import streamlit as st

from ...cdc import CDC, background, move_record, state
from ...cdc.main import DESTINATIONS
from ...connection.config import Settings
from ...copies.catalog import is_s3
from ...formatting import counted, human, local_time
from ...storage import s3
from ..parts.folder_picker import folder_input
from ..parts.s3_login import s3_login, s3_trouble, version
from ..parts.utils import duration_select, show_error
from .replication_setup import INTERVALS, PLACES


def progress(settings: Settings, pipeline: state.Pipeline) -> move_record.Move | None:
    """How far a move is, if there is one now, which is returned. Otherwise how the latest one ended."""
    if m := _under_way(settings):
        _live(settings)
    else:
        _outcome(move_record.load(settings.warehouse), pipeline)
    return m


def _under_way(settings: Settings) -> move_record.Move | None:
    """The move a process is working on now. After the switch that is deleting old files and restarting the schedule."""
    return move_record.load(settings.warehouse) if move_record.active(settings.warehouse) else None


@st.fragment(run_every=1)
def _live(settings: Settings) -> None:
    """The progress, asked again every second. The whole page is drawn again when the move has ended."""
    m = _under_way(settings)
    if m is None:
        st.rerun()
    with st.container(border=True):
        text, cancel = st.columns([5, 1], vertical_alignment="center")
        text.markdown(f"**Moving to** `{m.folder}`")
        st.progress(m.copied_bytes / m.bytes if m.bytes else 0.0,
                    f"Copying: {m.copied_files} of {counted(m.files, 'file')}, {human(m.copied_bytes)} of {human(m.bytes)}")
        if not m.unfinished:
            st.caption("Finishing…")
        elif move_record.cancel_requested(settings.warehouse):
            st.caption("Cancelling…")
        elif cancel.button("Cancel", width="stretch"):
            move_record.request_cancel(settings.warehouse)
            st.rerun(scope="fragment")


def section(settings: Settings, pipeline: state.Pipeline) -> None:
    """Choose another folder and move there."""
    with st.expander("Change destination", key="cdc_move_section", on_change="rerun") as opened:
        if opened.open:                                  # S3 isn't asked before
            _form(settings, pipeline)


def _outcome(m: move_record.Move | None, pipeline: state.Pipeline) -> None:
    """How the latest move ended. A message about one that worked goes away with the next one, or when it is closed."""
    if m is None or st.session_state.get("cdc_move_closed") == m.started_at:
        return
    if m.unfinished:                                     # and no process is working on it
        st.warning(f"The move to `{m.folder}` was interrupted. Nothing is lost: the next snapshot puts it right.")
        return
    if m.step == move_record.CANCELLED:
        message, show = f"The move was cancelled. The tables stay in `{m.source}`.", st.info
    elif m.step == move_record.FAILED:
        message, show = f"The move to `{m.folder}` failed: {m.message}. The tables stay in `{m.source}`.", st.error
    elif m.folder != pipeline.folder:                    # set up again since
        return
    else:
        old = ("The old files were deleted." if m.delete_old and not m.leftovers else
               "The old files are deleted by one of the next snapshots." if m.delete_old else
               f"The old files are still in `{m.source}`.")
        message, show = (f"Moved to `{m.folder}` on {local_time(m.finished_at)}. Replication continues from the same position. "
                         f"{old} Other tools that read the old folder need the new address."), st.success
    show(message)
    if m.step == move_record.FAILED and is_s3(m.folder):
        s3_trouble(m.message, "cdc_move_failed_login")
    st.button("Close this message", key="cdc_move_close", type="tertiary",
              on_click=lambda: st.session_state.update(cdc_move_closed=m.started_at))


def _form(settings: Settings, pipeline: state.Pipeline) -> None:
    """Where to, how often, and what happens to the old files."""
    now = pipeline.folder or str(settings.warehouse)
    st.markdown(f"**Now:** `{now}`")
    kind = st.radio("New destination", list(PLACES), index=list(PLACES).index(pipeline.destination), format_func=PLACES.get,
                    horizontal=True, key="cdc_move_kind")
    folder = _folder(kind, now)
    every_s = pipeline.every_s if kind == pipeline.destination else DESTINATIONS[kind][0]
    # The key has the destination in it, so that each one starts with its own interval.
    every_s = duration_select("Take a snapshot every", list(INTERVALS), every_s, f"cdc_move_every_{kind}")
    if not folder or not (plan := _preview(settings, folder)):
        return
    st.caption(f"{counted(plan.files, 'file')}, {human(plan.bytes)} will be copied to `{plan.folder}/{settings.namespace}`. Replication keeps running "
               "and pauses briefly at the end.")
    st.caption("Rows of earlier snapshots don't move, including those you took yourself. The list of snapshots and the change "
               "log stay.")
    delete_old = st.checkbox("Delete the old files after the move. Rows of earlier snapshots are then gone for good.",
                             key="cdc_move_delete")
    if st.button("Move", type="primary", key="cdc_move_start"):
        try:
            with st.spinner("Starting…"):
                background.start_move(settings, plan.folder, every_s, delete_old)
        except Exception as error:
            show_error(error, settings)
            return
        for key in ("cdc_move_checked", "cdc_move_section"):
            st.session_state.pop(key, None)
        st.rerun()


def _folder(kind: str, now: str) -> str:
    """The folder that was typed or chosen; "" if there is none yet."""
    if kind == "s3":
        s3_login("cdc_move_s3_login")
        return s3.typed(st.text_input("Folder in S3", key="cdc_move_s3", placeholder="s3://bucket/folder",
                                      help="The bucket must exist. A folder for the schema and table is added."))
    if "cdc_move_folder" not in st.session_state:
        st.session_state.cdc_move_folder = "" if is_s3(now) else now
    folder = folder_input("Folder", "cdc_move_folder", help="On the computer pg2lake runs on. A folder for the schema and "
                                                            "table is added.").strip()
    if folder == now:
        st.caption("Choose another folder to see what will be copied.")
        return ""
    return folder


def _preview(settings: Settings, folder: str):
    """What the move would copy, or None after saying why it can't. Asked again when the folder, the login or the size of
    the tables can have changed."""
    asked = folder, version(), str(settings.warehouse), state.load(settings.warehouse).position
    if st.session_state.get("cdc_move_checked", (None,))[0] != asked:
        try:
            with st.spinner("Checking the folder…"):
                found = CDC(settings).move_preview(folder), ""
        except Exception as error:
            found = None, s3.explain(error) or str(error)
        st.session_state.cdc_move_checked = asked, *found
    _, plan, problem = st.session_state.cdc_move_checked
    if problem:
        st.error(problem)
        if st.button("Try again", key="cdc_move_again"):
            st.session_state.pop("cdc_move_checked")
            st.rerun()
    return plan
