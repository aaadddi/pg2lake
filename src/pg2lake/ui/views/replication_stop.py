"""Stopping a replication: the popup that asks what should happen to new changes, and the reminder while it doesn't run.

A source may keep its log for a replication that is stopped, until its disk is full, or delete changes that were never read. The log
can't be freed alone, because it holds what isn't copied yet, so the user chooses: pause and keep it, or end the replication. What
happens in each case differs between the sources: TEXTS in their log modules. The same reminder is on the home page (paused.py).
"""

from collections.abc import Callable

import streamlit as st

from ...cdc import CDC, CDCError, background, state
from ...cdc.main import UsedElsewhere
from ...connection import workspaces
from ...connection.config import Settings
from ...formatting import human, time_ago
from ...sources import logs
from ..parts.utils import PAGE_VIEW_KEY, show_error
from .replication_setup import AFTER_A_RESTART

ASK = "cdc_ask_stop"                 # in st.session_state: (name of the replication, STOP or END) while the popup is open
ENDED = "cdc_ended"                  # and what to say after one was ended
STOP, END = "stop", "end"
PAUSE_CHOICE, END_CHOICE = "Pause", "End the replication"


def ask(name: str, what: str = STOP) -> None:
    """Open the popup when its page is drawn next. STOP offers both choices, END only the second."""
    st.session_state[ASK] = (name, what)


def asked() -> str | None:
    """The replication that the popup is about, if it is open."""
    return st.session_state.get(ASK, (None,))[0]


def close() -> None:
    """Close the popup. Nothing is stopped."""
    st.session_state.pop(ASK, None)


def popup(settings: Settings) -> None:
    """The popup, if it is open for this replication. `settings` are those of its workspace."""
    name = workspaces.name_of(settings)
    if asked() != name:
        return
    texts, only_end = logs.of(settings).TEXTS, st.session_state[ASK][1] == END
    ending = f"{texts.ends} Your copies stay, but are no longer updated. Starting again copies the tables from the beginning."

    @st.dialog(f"End {name}?" if only_end else "What should happen to new changes?", on_dismiss=close)
    def contents() -> None:
        """The popup's contents."""
        if only_end:
            st.write(ending)
        elif st.radio("What should happen to new changes?", [PAUSE_CHOICE, END_CHOICE], label_visibility="collapsed", key="cdc_stop_choice",
                      captions=[f"You can continue later. {texts.stopped}", ending]) == PAUSE_CHOICE:
            if st.button("Pause", type="primary", key="cdc_pause"):
                _pause(settings)
            return
        end_form(settings, END_CHOICE, "popup")

    contents()


def _pause(settings: Settings) -> None:
    """Stop the schedule. The log stays where it is."""
    try:
        with st.spinner("Finishing the current capture…"):
            stopped = background.stop(settings)
            st.session_state.cdc_message = None if stopped else "It will stop when the current capture is done."
    except Exception as error:
        show_error(error, settings)
        return
    close()
    st.rerun()


def end_form(settings: Settings, label: str, key: str) -> None:
    """The box to tick, and the button that removes the replication. `key` tells this form from others on the page."""
    sure, force = st.checkbox("I understand that starting again needs a new first snapshot", key=f"cdc_end_sure_{key}"), False
    used_elsewhere = f"used_elsewhere_{settings.warehouse}"
    if st.session_state.get(used_elsewhere):
        st.warning("Another copy of this project has gone on with this replication, on another computer or before a backup was "
                   "put back. Removing it here would end it there too.")
        force = st.checkbox("That copy no longer exists. Remove the replication anyway", key=f"cdc_end_force_{key}")
        sure = sure and force
    if not st.button(label, disabled=not sure, key=f"cdc_end_{key}"):
        return
    try:
        with st.spinner("Ending the replication…"):
            _end(settings, force)
            st.session_state.pop(used_elsewhere, None)
            st.session_state[ENDED] = f"{workspaces.name_of(settings)} was ended. {logs.of(settings).TEXTS.ends}"
            st.session_state[PAGE_VIEW_KEY] = None
            close()
    except UsedElsewhere:
        st.session_state[used_elsewhere] = True
    except Exception as error:
        show_error(error, settings)
        return
    st.rerun()


def _end(settings: Settings, force: bool) -> None:
    """Stop the schedule and remove the replication. Draws nothing, so that Streamlit can't end it halfway."""
    state.refuse_newer(state.load(settings.warehouse))         # before the schedule is stopped: we couldn't start it again
    if state.runner_active(settings.warehouse) and not background.stop(settings):
        raise CDCError("The schedule is still finishing its current capture, and stops after it. Try again then.")
    CDC(settings).drop(force)


def show_ended() -> None:
    """Say once that a replication was ended."""
    if message := st.session_state.pop(ENDED, None):
        st.success(message)


# ---------------------------------------------------------------- the reminder

def how_long(settings: Settings) -> str:
    """Since when it doesn't run, and why: "Paused 20 h ago." Read from the saved plan each time, because a capture can also be made
    elsewhere, such as by `cdc run --once`, while a page is open."""
    p = state.load(settings.warehouse)
    last = f" Last capture {time_ago(p.last_run['at'])}." if p and p.last_run else ""
    if requested := state.last_stop_request(settings.warehouse):
        return f"Paused {time_ago(requested / 1e9)}."
    if state.interrupted(settings.warehouse):
        return f"Interrupted: this computer or pg2lake stopped while it was running.{last}"
    if p and p.last_error:                               # also if the first capture failed, so that there is no last one
        return f"Not running. The last run failed {time_ago(p.last_error['at'])}.{last}"
    return f"Not running.{last}" if last else "The schedule was never started."


def what_waits(settings: Settings, held_bytes: int | None) -> str:
    """What the source does with new changes meanwhile. `held_bytes` is how much log it keeps, if that is known."""
    source = logs.of(settings)
    size = "" if source.SAVES_LOG or not held_bytes else f" {source.TEXTS.kept}: {human(held_bytes)}."
    return f"{source.TEXTS.stopped}{size}"


def start_label(last_run: float | None) -> str:
    """What the button that starts it says."""
    return "Start again" if last_run else "Start the schedule"


@st.fragment(run_every=5)
def _since(settings: Settings, ask_now: Callable[[], dict | None]) -> None:
    """Since when it doesn't run, and how much log is kept. Asked again every 5 seconds, like the numbers above it."""
    now = ask_now()
    not_kept = bool(now and (now["why_lost"] or now["read_elsewhere"]))          # lost already, or kept for another copy of the project
    st.markdown(f"**{how_long(settings)}**" + ("" if not_kept else f" {what_waits(settings, now and now['held_bytes'])}"))


def reminder(settings: Settings, pipeline: state.Pipeline, ask_now: Callable[[], dict | None]) -> None:
    """On the page of a replication that doesn't run: since when, what that means, and both ways on. It stays until one is taken.
    `ask_now` gives CDC.status(), or None if the source can't be asked."""
    last_run = pipeline.last_run["at"] if pipeline.last_run else None
    with st.container(border=True):
        _since(settings, ask_now)
        start, end, _ = st.columns([1, 1, 2])
        end.button(END_CHOICE, key="cdc_reminder_end", width="stretch", on_click=ask, args=(workspaces.name_of(settings), END))
        if not start.button(start_label(last_run), type="primary", key="cdc_start", width="stretch"):
            return
    try:
        with st.spinner("Starting…"):
            background.start(settings)
    except Exception as error:
        show_error(error, settings)
        return
    st.session_state.cdc_message = f"The schedule is running, also when this page is closed. {AFTER_A_RESTART}"
    st.rerun()
