"""The box at the top right of a page: which database it is about, and a list to switch to another connection."""

import streamlit as st

from ... import sources
from ...connection import connections
from ...connection.config import Settings, describe
from ...formatting import plain
from ..views import home

PICK_KEY = "source_pick"
WANTED_KEY = "source_wanted"            # the connection just picked, until it is opened


def title(text: str, settings: Settings) -> None:
    """A page's title, with the source on its right."""
    left, right = st.columns([3, 2], vertical_alignment="top")
    left.title(text)
    with right.container(border=True):
        _source(settings)


def _source(settings: Settings) -> None:
    """The open connection, as a list of all of them, with its address below."""
    current = connections.connection_id(settings)
    items = {current: (home.name_of(settings), settings, False)}
    try:
        items |= {i: v for i, v in home.items()[0].items() if i != current}
    except ValueError:                              # the saved list is damaged: the home page says so
        pass
    wanted = st.session_state.pop(WANTED_KEY, None)
    st.session_state[PICK_KEY] = current            # until another one is open, this page is about this one
    st.selectbox("Source", list(items), key=PICK_KEY, on_change=_want, format_func=lambda i: f"{home.ICONS[items[i][1].kind]} {items[i][0]}",
                 help="Pick another connection to see this page for it. New ones are made under “All connections”.")
    st.caption(f"{sources.LABELS[settings.kind]} · {plain(describe(settings))}  \n"
               f"{home.SCHEMA_LABEL[settings.kind]} {plain(settings.schema)}")
    if wanted in items and wanted != current:
        name, other, locked = items[wanted]
        if locked:
            home.ask_password(wanted, name, other, stay=True)
        else:
            home.open_(other, name, stay=True)


def _want() -> None:
    """Remember what was picked."""
    st.session_state[WANTED_KEY] = st.session_state[PICK_KEY]
