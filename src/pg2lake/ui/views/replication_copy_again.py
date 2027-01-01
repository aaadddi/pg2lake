"""The part of a replication's page that copies all its tables again, for when the copies can't be continued: changes were
deleted before they were read, or a table was altered. It can also be done at any time, such as after changes that weren't logged.

pg2lake never does it by itself, because it reads the tables completely: the user sees how large they are, and decides.
"""

import pandas as pd
import streamlit as st

from ... import sources
from ...cdc import CDC, background, state
from ...connection.config import Settings, redact
from ...formatting import human
from ..parts.utils import show_error


def reason(pipeline: state.Pipeline, now: dict | None) -> str:
    """Why the tables have to be copied again, or "" if they don't. `now` is CDC.status(), if the source could be asked."""
    if now and now["read_elsewhere"]:                    # a new copy here would end the other one's replication
        return ""
    return (now or {}).get("why_lost") or pipeline.needs_new_copy


def section(settings: Settings, pipeline: state.Pipeline, why: str) -> None:
    """What happened, and the way to a new copy."""
    st.error(f"**This replication can't go on.** {why.rstrip('.')}.")
    st.caption("The copies stay as they are, and can still be read. To go on, the tables have to be copied again.")
    _ask(settings, pipeline)


def by_hand(settings: Settings, pipeline: state.Pipeline) -> None:
    """The same for a replication that works."""
    with st.expander("Copy the tables again"):
        st.caption("Only needed if the copies may be wrong, such as after changes that weren't logged.")
        _ask(settings, pipeline)


def _ask(settings: Settings, pipeline: state.Pipeline) -> None:
    """A button, and after it what the copy means for the database, to be confirmed."""
    asked = f"copy_again_{settings.warehouse}"
    if not st.session_state.get(asked):
        if st.button("Copy the tables again…"):
            st.session_state[asked] = True
            st.rerun()
        return
    with st.container(border=True):
        st.markdown(f"**This reads every row of these tables from {sources.LABELS[settings.kind]} again**")
        _sizes(settings, pipeline.tables)
        st.caption("The settings stay the same, and the schedule starts afterwards. Until the new copies are complete, the present ones "
                   "can be read. The lists of snapshots and changes stay, but the rows of earlier snapshots can't be opened any more.")
        sure = st.checkbox("I understand that this loads the database", key=f"{asked}_sure")
        copy, cancel, _ = st.columns([2, 2, 5])
        if cancel.button("Not now", width="stretch"):
            del st.session_state[asked]
            st.rerun()
        if not copy.button("Copy now", type="primary", disabled=not sure, width="stretch"):
            return
        try:
            with st.spinner("Copying the tables again…"):
                problem = _copy(settings)
        except Exception as error:
            show_error(error, settings)
            return
    del st.session_state[asked]
    st.session_state["cdc_problem" if problem else "cdc_message"] = problem or "The tables were copied again. The schedule is running."
    st.rerun()


def _sizes(settings: Settings, tables: list[str]) -> None:
    """How large the tables are, as the database estimates it."""
    try:
        found = sources.all_table_stats(settings)
    except Exception as error:
        show_error(error, settings)
        return
    st.dataframe(pd.DataFrame([{"table": t, "rows, about": f"{rows:,}" if rows is not None else "—", "size": human(size) if size is not None else "—"}
                               for t in tables for rows, size in [found.get(t, (None, None))]]), hide_index=True, width="stretch")


def _still_works(settings: Settings) -> bool:
    """After a new copy that failed: did it end before anything was changed?"""
    p = state.load(settings.warehouse)
    return p is not None and p.state == "replicating" and not p.needs_new_copy


def _start_again(settings: Settings, error: Exception) -> None:
    """Start the schedule that was stopped for a new copy, which `error` prevented. If that fails too, say both."""
    try:
        background.start(settings)
    except Exception as second:
        raise ValueError(f"{str(error).rstrip('.')}. The schedule was stopped for the copy, and didn't start again: {second}") from error


def _copy(settings: Settings) -> str:
    """Stop the schedule, copy, and start it. Returns why it didn't start, or "". Draws nothing, so that Streamlit can't end it halfway
    when the page is closed."""
    state.refuse_newer(state.load(settings.warehouse))         # before the schedule is stopped: we couldn't start it again
    active = state.runner_active(settings.warehouse)
    was_running = active and not state.stop_requested(settings.warehouse)          # else the user has stopped it, and it is ending
    if active and not background.stop(settings):
        if was_running:
            background.withdraw_stop(settings)
        raise ValueError("The schedule is still busy with a capture, so nothing was copied. Try again when that is done.")
    try:
        CDC(settings).start_over()
    except Exception as error:
        if was_running and _still_works(settings):
            _start_again(settings, error)
        raise
    try:
        background.start(settings)
    except Exception as error:                           # the copies are ready: the page has the button to start it
        return f"The tables were copied again, but the schedule didn't start: {redact(str(error), settings.dsn, settings.kind)}"
    return ""
