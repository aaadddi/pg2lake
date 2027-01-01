"""On the home page: the reminder of replications that don't run, because someone stopped them or an error did.

Their database may keep its log for them until its disk is full, or delete changes that are then lost, and nothing else would say so
while no page of theirs is open. Interrupted ones are in recovery.py, which also starts these again and asks for passwords.
"""

from collections.abc import Callable

import streamlit as st

from ...connection.config import Settings
from ...formatting import counted, plain
from . import recovery, replication_stop
from .recovery import Row


def render(rows: list[Row], held: dict[str, dict[str, int]], end: Callable[[Row], None]) -> None:
    """One line for each, with both ways on. `held` is {connection id: {replication: bytes of log kept for it}}, for the databases that
    could be asked. `end(row)` opens the page where one is ended."""
    if not rows:
        return
    with st.container(border=True):
        st.subheader(f"{counted(len(rows), 'replication')} {'is' if len(rows) == 1 else 'are'} not running")
        for r in rows:
            text, start, stop = st.columns([4, 1.3, 1.3], vertical_alignment="center")
            text.markdown(f"**{plain(r.label)}:** {_what(r.settings, r, held.get(r.connection, {}).get(r.found.name))}")
            if start.button(replication_stop.start_label(r.found.last_run), key=f"paused_start_{r.id}", width="stretch"):
                recovery.start([r])
                st.rerun()
            if stop.button(replication_stop.END_CHOICE, key=f"paused_end_{r.id}", width="stretch"):
                end(r)


def _what(settings: Settings, r: Row, held_bytes: int | None) -> str:
    """Since when it doesn't run, and what its database does meanwhile. The last part is missing if a package for its kind is."""
    since = replication_stop.how_long(r.found.settings, r.found.last_run)
    try:
        return f"{since} {replication_stop.what_waits(settings, held_bytes)}"
    except ImportError:
        return since
