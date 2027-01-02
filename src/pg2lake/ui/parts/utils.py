"""Small helpers shared by the interface's pages."""

import pandas as pd
import streamlit as st

from ...connection.config import Settings, redact
from ...maintenance.health import parse_duration
from ...formatting import duration_label

BUTTON_COLUMN = "button"
PAGE_VIEW_KEY = "page_view"          # what is opened within the page: a list, one snapshot...


def forget_view_of_other_page(path: str) -> None:
    """Start every page at its summary when it is opened. `path` is the page about to be shown."""
    if st.session_state.get("shown_page") != path:
        st.session_state[PAGE_VIEW_KEY] = None
        st.session_state.shown_page = path


def figures(values: dict[str, str], notes: dict[str, str] | None = None) -> None:
    """The numbers at the top of a page: {label: value}, in boxes that move to a next line rather than cut a number
    off. `notes` are shown behind a question mark."""
    with st.container(horizontal=True):
        for label, value in values.items():
            st.metric(label, value, border=True, width="content", help=(notes or {}).get(label))


def ms(seconds: float | None) -> str:
    """Seconds as "12.3 ms", or "1.2 s" from 10 seconds up."""
    if seconds is None:
        return "—"
    return f"{seconds * 1000:,.1f} ms" if seconds < 10 else f"{seconds:,.1f} s"


def table_with_more(frame: pd.DataFrame, main: list[str], key: str, column_config: dict | None = None) -> None:
    """A table that shows its main columns first, and the others when asked."""
    everything = st.session_state.get(f"{key}_all", False)
    st.dataframe(frame, hide_index=True, width="stretch", column_config=column_config,
                 column_order=None if everything else main)
    st.toggle("Show all columns", key=f"{key}_all")


def table_with_button(rows: list[dict], label: str, key: str) -> int | None:
    """A table with the same button at the end of every row. Returns the number of the row whose button was just
    pressed, from 0."""
    click_key = f"{key}_click"
    button = st.column_config.ButtonColumn("", width="small", key=click_key)
    st.dataframe(pd.DataFrame([{**row, BUTTON_COLUMN: label} for row in rows]), hide_index=True, width="stretch",
                 height="content", key=key, column_config={BUTTON_COLUMN: button})
    click = st.session_state.get(click_key)
    return click.row if click and click.row < len(rows) else None


def page_buttons(key: str, more: bool) -> None:
    """"Newer" and "Older" under a long list. st.session_state[key] is the page number, from 0."""
    page = st.session_state[key]
    if not page and not more:
        return
    newer, older, _ = st.columns([1, 1, 2])
    newer.button("Newer", key=f"{key}_newer", disabled=not page, width="stretch", on_click=_go_to_page, args=(key, page - 1))
    older.button("Older", key=f"{key}_older", disabled=not more, width="stretch", on_click=_go_to_page, args=(key, page + 1))


def _go_to_page(key: str, page: int) -> None:
    """Turn to another page of a list."""
    st.session_state[key] = page


def show_error(error: Exception, settings: Settings) -> None:
    """Show an error without the connection's password."""
    st.error(redact(str(error), settings.dsn, settings.kind))


def duration_select(label: str, choices: list[str], current: float, key: str, help: str | None = None) -> float:
    """A list of durations ("5m", "1h"), as seconds. The current value is offered even if it isn't a choice."""
    options = sorted({float(parse_duration(c)) for c in choices} | {float(current)})
    return st.selectbox(label, options, index=options.index(float(current)), format_func=duration_label, key=key, help=help)
