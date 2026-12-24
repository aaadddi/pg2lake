"""Small helpers shared by the interface's pages."""

import streamlit as st

from .config import Settings, redact
from .doctor import parse_duration
from .formatting import duration_label


def show_error(error: Exception, settings: Settings) -> None:
    """Show an error without the connection's password."""
    st.error(redact(str(error), settings.dsn, settings.kind))


def duration_select(label: str, choices: list[str], current: float, key: str, help: str | None = None) -> float:
    """A list of durations ("5m", "1h"), as seconds. The current value is offered even if it isn't a choice."""
    options = sorted({float(parse_duration(c)) for c in choices} | {float(current)})
    return st.selectbox(label, options, index=options.index(float(current)), format_func=duration_label, key=key, help=help)
