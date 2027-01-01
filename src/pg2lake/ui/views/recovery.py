"""On the home page: replications that ended with the computer or by a crash, and going on with them.

The user chooses which ones. Passwords aren't saved, so those that are needed are asked for in one popup. What became of each is
shown until it is closed. The work is done by cdc/recovery.py.
"""

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import pandas as pd
import streamlit as st

from ...cdc.recovery import FAILED, LOST, Interrupted, Outcome, interrupted, paused, recover
from ...connection import workspaces
from ...connection.config import Settings, make_settings
from ...formatting import counted, plain, time_ago
from ...sources import LABELS
from ..parts.s3_login import s3_trouble

ASK, RESULTS, HIDDEN = "recovery_ask", "recovery_results", "recovery_hidden"       # in st.session_state


@dataclass(frozen=True, eq=False)
class Row:
    """An interrupted or paused replication of the connection with this id. locked: its password has to be typed first."""
    connection: str
    label: str
    settings: Settings
    locked: bool
    found: Interrupted

    @property
    def id(self) -> str:
        """The same after every rerun."""
        return f"{self.connection}/{self.found.name}"


def render(connections: dict[str, tuple[str, Settings, bool]], probe: Callable[[Settings], tuple[bool, str]]) -> None:
    """What was recovered, and what still can be. `connections` is {id: (name, settings, locked)}, also of archived ones: their
    replication goes on as well. `probe(settings)` says whether a database lets us in, and if not, why."""
    _show_results()
    hidden = st.session_state.get(HIDDEN, set())
    rows = [r for r in _rows(connections, interrupted) if r.id not in hidden]
    waiting = st.session_state.get(ASK, {})
    if asked := [r for r in rows + (paused_rows(connections) if waiting else []) if r.id in waiting]:
        _ask_passwords(asked, probe)
    else:
        st.session_state.pop(ASK, None)
    if not rows:
        return
    with st.container(border=True):
        st.subheader("1 replication was interrupted" if len(rows) == 1 else f"{len(rows)} replications were interrupted")
        st.caption("This computer or pg2lake stopped while they were running, so their copies are no longer kept up to date. Choose "
                   "which ones to go on with. Your database may delete changes that wait for too long.")
        chosen = _choose(rows)
        recover_button, later, _ = st.columns([2, 1, 3])
        if recover_button.button("Recover selected", type="primary", disabled=not chosen, key="recovery_start", width="stretch"):
            start(chosen)
            st.rerun()
        if later.button("Not now", key="recovery_later", width="stretch", help="They are listed again the next time you open pg2lake."):
            st.session_state[HIDDEN] = hidden | {r.id for r in rows}
            st.rerun()


def start(rows: list[Row]) -> None:
    """Go on with these, after asking for the passwords that are needed. The page has to be drawn again afterwards."""
    if any(r.locked for r in rows):
        st.session_state[ASK] = {r.id: "" for r in rows}
    else:
        _recover({r: r.settings for r in rows})


def paused_rows(connections: dict[str, tuple[str, Settings, bool]]) -> list[Row]:
    """Those that were stopped, for the reminder (paused.py)."""
    return _rows(connections, paused)


def _rows(connections: dict[str, tuple[str, Settings, bool]], find: Callable[[Settings], list[Interrupted]]) -> list[Row]:
    """Every replication that `find` gives. One that isn't the main one is shown with its name."""
    return [Row(i, name if found.name == workspaces.MAIN else f"{name} · {found.name}", settings, locked, found)
            for i, (name, settings, locked) in connections.items() for found in find(settings)]


def _choose(rows: list[Row]) -> list[Row]:
    """The table. All rows are chosen at first."""
    event = st.dataframe(pd.DataFrame([{
        "name": r.label, "type": LABELS[r.settings.kind], "tables": len(r.found.tables),
        "last update": time_ago(r.found.last_run) if r.found.last_run else "—",
        "password": "Required" if r.locked else "Not needed"} for r in rows]), hide_index=True, width="stretch",
        # Other rows, another widget: a choice is remembered by row number.
        key="recovery_rows_" + "_".join(r.id for r in rows), on_select="rerun", selection_mode="multi-row",
        selection_default={"selection": {"rows": list(range(len(rows)))}})
    return [rows[n] for n in event["selection"]["rows"] if n < len(rows)]


def _ask_passwords(rows: list[Row], probe) -> None:
    """The popup with one field for each database that needs its password, however many of its replications are waiting."""
    def close() -> None:
        """Nothing is started."""
        st.session_state.pop(ASK, None)

    needed = {r.connection: r for r in rows if r.locked}

    @st.dialog("Password required", on_dismiss=close)
    def ask() -> None:
        """The popup's contents."""
        st.write(f"pg2lake doesn't save passwords. To go on, it needs the one for {counted(len(needed), 'database')}:")
        with st.form("recovery_passwords", border=False):
            typed = {}
            for i, r in needed.items():
                name = r.label.removesuffix(f" · {r.found.name}")
                typed[i] = st.text_input(f"{name} ({LABELS[r.settings.kind]})", type="password", key=f"recovery_password_{i}",
                                         help="Kept in this browser session only.")
                if why := st.session_state[ASK].get(r.id):
                    st.error(why)
            if not st.form_submit_button("Recover", type="primary"):
                return
        _unlock_and_recover(rows, typed, probe)
        st.rerun()                       # the whole page. The popup opens again if a password was wrong

    ask()


def _unlock_and_recover(rows: list[Row], typed: dict[str, str], probe) -> None:
    """Start every replication whose database lets us in. The others stay in the popup, with the reason."""
    ready = {i: make_settings(r.settings.dsn, typed[i], r.settings.schema, r.settings.home, r.settings.kind)
             for r in rows if (i := r.connection) in typed and typed[i]}
    with st.spinner("Checking the passwords…"), ThreadPoolExecutor(max(1, len(ready))) as pool:
        answers = dict(zip(ready, pool.map(probe, ready.values())))
    for i, (ok, _) in answers.items():
        if ok:
            st.session_state.passwords[i] = typed[i]
            st.session_state.get("probes", {}).pop(i, None)
    can_start, wrong = {}, {}
    for r in rows:
        ok, why = answers.get(r.connection, (False, "Enter the password")) if r.connection in typed else (True, "")
        if ok:
            can_start[r] = ready.get(r.connection, r.settings)
        else:
            wrong[r.id] = why
    if wrong:
        st.session_state[ASK] = wrong
    else:
        st.session_state.pop(ASK, None)
    _recover(can_start)


def _recover(rows: dict[Row, Settings]) -> None:
    """Go on with these, all at the same time, and remember what became of each."""
    if not rows:
        return
    with st.spinner("Checking that no change was lost, and starting…"), ThreadPoolExecutor(len(rows)) as pool:
        outcomes = pool.map(recover, [workspaces.workspace(settings, r.found.name) for r, settings in rows.items()])
        done = {r.id: (r, outcome) for r, outcome in zip(rows, outcomes)}
    st.session_state[RESULTS] = st.session_state.get(RESULTS, {}) | done


def _show_results() -> None:
    """What became of those that were recovered, until it is closed."""
    results: dict[str, tuple[Row, Outcome]] = st.session_state.get(RESULTS, {})
    if not results:
        return
    if running := [plain(r.label) for r, o in results.values() if o.state not in (LOST, FAILED)]:
        st.success(f"Running again: {', '.join(running)}")
    for r, outcome in results.values():
        if outcome.state == LOST:
            st.error(f"{plain(r.label)} can't go on. {outcome.message}")
            st.caption(_new_copy(r))
        elif outcome.state == FAILED:
            st.error(f"{plain(r.label)} didn't start: {outcome.message}")
        elif outcome.s3:
            st.warning(f"{plain(r.label)} is running, but S3 can't be used: {outcome.s3}")
    if trouble := next((o.s3 for _, o in results.values() if o.s3), ""):
        s3_trouble(trouble, "recovery_s3_login")
    if st.button("Close", key="recovery_close"):
        del st.session_state[RESULTS]
        st.rerun()


def _new_copy(r: Row) -> str:
    """How to copy the tables again. pg2lake never does it by itself, because it reads them completely."""
    return (f"The copy stays as it was. A new one reads the whole tables, so it is up to you when: open {plain(r.label)}, and choose "
            "**Copy the tables again** on its Replication page.")
