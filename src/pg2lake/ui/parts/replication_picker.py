"""Which replication the History, Snapshots and Changes pages show. Only asked if there are several."""

import streamlit as st

from ...cdc import replications
from ...connection import workspaces
from ...connection.config import Settings
from .utils import PAGE_VIEW_KEY

WIDGET_KEY = "replication_pick"
CHOSEN_KEY = "replication_chosen"         # Streamlit forgets a widget's value on pages without it
PAGE_NUMBER_KEYS = ("snapshots_page", "history_page", "changes_page")


def choose(settings: Settings) -> Settings:
    """The workspace to show: the user's choice, kept from page to page."""
    found = replications.with_history(settings)
    if len(found) < 2:
        return next(iter(found.values()), workspaces.project(settings))
    chosen = st.session_state.get(CHOSEN_KEY)
    st.session_state[WIDGET_KEY] = chosen if chosen in found else next(iter(found))
    return found[st.selectbox("Replication", list(found), key=WIDGET_KEY, on_change=_choose)]


def _choose() -> None:
    """Remember the choice, and close what was opened on the page: it belongs to the previous one."""
    st.session_state[CHOSEN_KEY] = st.session_state[WIDGET_KEY]
    st.session_state[PAGE_VIEW_KEY] = None
    for key in PAGE_NUMBER_KEYS:
        if key in st.session_state:
            st.session_state[key] = 0
