"""The Verify page: whether each table's copies are identical to the source, and every earlier check.

The results come from verify/checks.py, so checks made from the command line or Python are listed here too.
"""

import pandas as pd
import streamlit as st

from ... import sources
from ...cdc.moment import replicated
from ...connection import workspaces
from ...connection.config import Settings
from ...copies.details import destination, locations
from ...formatting import local_time, plain, shorten, time_ago
from ...query.runner import VERIFY_TIMEOUT_S, all_keys, split_key, target_label, verify_all
from ...verify import checks
from ...verify.checks import Check, CopyCheck
from ...verify.rowcheck import DIFFERENT, FAILED, MATCHED, OUTDATED, WAITING
from ..parts import places, source_box
from ..parts.s3_login import s3_trouble
from ..parts.utils import PAGE_VIEW_KEY, duration_select, figures, page_buttons, table_with_button

PER_PAGE = 10
NARROW_FOLDERS = {"destination": st.column_config.TextColumn(width="medium", help="Click a cell to see the whole folder")}
PAGE_KEY = "earlier_checks_page"
EXAMPLES_KEY = "check_examples"           # (check id, {key: example rows}) of the check just made: they aren't saved

TEXT = {MATCHED: "✓ identical", OUTDATED: "↻ source changed", DIFFERENT: "✗ different", FAILED: "✗ couldn't be checked",
        WAITING: "… not up to date in time"}
NOT_CHECKED, PARTLY = "not checked", "partly checked"


def render(settings: Settings, engines: dict, source_tables: list[str], problems: dict) -> None:
    """The list of tables, one table, or one earlier check, depending on what was clicked."""
    source_box.title("Verify", settings)
    keys = {t: all_keys(engines, t) for t in sorted({t for e in engines.values() for ts in e.targets.values() for t in ts})}
    view = st.session_state.get(PAGE_VIEW_KEY)
    if view and view[0] == "check":
        _one_check(settings, *view[1:])
    elif view and view[1] in keys:
        _one_table(settings, engines, view[1], keys[view[1]], view[1] in source_tables, problems)
    else:
        _all_tables(settings, keys)


def _go_to(*view) -> None:
    """Show a table ("table", name), a check ("check", table, id) or, with nothing, the list."""
    st.session_state[PAGE_VIEW_KEY] = view or None


def _all_tables(settings: Settings, keys: dict[str, list[str]]) -> None:
    """How many tables are proven identical, then each with its last result."""
    label = sources.LABELS[settings.kind]
    st.caption(f"Compares every row of every copy with {label}, in all columns.")
    if not keys:
        st.info("There are no copies to check yet. Make some on the Convert or Replication page.")
        return
    past = {t: [] for t in keys}
    for check in checks.history(settings.warehouse):
        if check.table in past:
            past[check.table].append(check)
    found = {t: checks.newest(settings, t, ks, past[t]) for t, ks in keys.items()}
    states = {t: _state(results) for t, results in found.items()}
    figures({"Identical": f"{sum(s == MATCHED for s in states.values())} / {len(keys)}",
             "Source changed": str(sum(s == OUTDATED for s in states.values())),
             "Different": str(sum(s == DIFFERENT for s in states.values())),
             "Not fully checked": str(sum(s not in (MATCHED, OUTDATED, DIFFERENT) for s in states.values()))},
            {"Identical": "Tables whose copies were all proven identical when they were last checked",
             "Source changed": "Tables that changed after a copy was made, or in a way the database didn't log. Details says how the copy is "
                               "brought up to date",
             "Different": "Tables with a copy that is damaged, or that has no fingerprint to tell",
             "Not fully checked": "Tables with a copy that wasn't checked since it was made, or couldn't be"})
    clicked = table_with_button([{
        "table": t, "result": TEXT.get(states[t], states[t]),
        "copies identical": f"{sum(r is not None and r.status == MATCHED for r in results.values())} of {len(results)}",
        "destination": shorten(", ".join(dict.fromkeys(destination(settings, t, p) for p in locations(settings, t).values())), 40),
        "last check": time_ago(past[t][0].checked_at) if past[t] else "never"} for t, results in found.items()],
        "Details", key="checked_tables")
    if clicked is not None:
        st.session_state[PAGE_KEY] = 0
        _go_to("table", list(keys)[clicked])
        st.rerun()


def _state(results: dict[str, CopyCheck | None]) -> str:
    """A table's status: a difference counts most, then a copy that was never checked."""
    known = [r.status for r in results.values() if r]
    if DIFFERENT in known:
        return DIFFERENT
    if not known:
        return NOT_CHECKED
    return PARTLY if None in results.values() else checks.worst(known)


def _one_table(settings: Settings, engines: dict, table: str, keys: list[str], in_source: bool, problems: dict) -> None:
    """The newest result of each copy, a button to check again, and the earlier checks."""
    st.button("All tables", icon=":material/arrow_back:", on_click=_go_to)
    st.subheader(plain(table))
    live = {t for t in map(workspaces.target_of, workspaces.every(settings).values())
            if replicated(workspaces.of_target(settings, t), table)}
    where = locations(settings, table)
    st.caption("Replicated: its Iceberg copy is brought up to date first, then compared at one moment, "
               "so your application can keep writing."
               if live else "Compared with the source as it is now, and with what was written to the copy.")
    duck, copies = engines["duckdb"], list(dict.fromkeys(split_key(key)[1] for key in keys))
    chosen = st.multiselect("Copies to check", copies, default=places.chosen_first(duck, copies, table),
                            key=f"check_copies_{table}", format_func=lambda copy: f"{target_label(copy)} · {destination(settings, table, where.get(copy, ''))}",
                            help="Only these are read. A copy in S3 is downloaded to compare it.")
    checking = [key for key in keys if split_key(key)[1] in chosen]
    button, limit, _ = st.columns([2, 2, 3], vertical_alignment="bottom")
    timeout = VERIFY_TIMEOUT_S
    if live & set(chosen):
        with limit:
            timeout = duration_select("Wait for it to be up to date", ["1m", "5m", "30m"], VERIFY_TIMEOUT_S, "check_timeout")
    if button.button("Check now", type="primary", width="stretch",
                     disabled=not in_source or not checking):
        with st.spinner("Comparing every row…"):
            results = verify_all(settings, engines, table, checking, timeout)
        if latest := checks.history(settings.warehouse, table, 1):
            st.session_state[EXAMPLES_KEY] = (latest[0].id, {r.key: r.example for r in results if r.example})
        st.session_state[PAGE_KEY] = 0
    if not in_source:
        st.caption("The source has no such table now, so there is nothing to compare with.")

    past = checks.history(settings.warehouse, table)
    found = checks.newest(settings, table, keys, past)
    if past:
        last = past[0]
        numbers = {"Copies identical": f"{sum(r is not None and r.status == MATCHED for r in found.values())} / {len(keys)}",
                   "Last check": time_ago(last.checked_at)}
        if last.position:
            numbers["Log position"] = last.position
        figures(numbers, {"Last check": local_time(last.checked_at),
                          "Log position": f"Both sides were read at this place in {sources.LABELS[settings.kind]}'s log"})
    st.dataframe(pd.DataFrame([{
        "copy": target_label(key), "result": TEXT[r.status] if r else NOT_CHECKED,
        "checked": time_ago(r.check.checked_at) if r else "—", "destination": where.get(split_key(key)[1], "—"),
        "details": r.message if r else ""}
        for key, r in found.items()]), hide_index=True, width="stretch", column_config=NARROW_FOLDERS)
    _explain([(key, r.status, _with_example(r.check, key, r.message)) for key, r in found.items() if r])
    s3_trouble(" ".join(r.message for r in found.values() if r and r.status == FAILED), "verify_s3_login")
    unread = {}                           # {engine: the copies it can't open}
    for name, reasons in problems.items():
        target, _, of = name.partition(".")
        for engine in {e for es in reasons.values() for e in es} if of == table else ():
            unread.setdefault(engine, []).append(target_label(target))
    for engine, copies in sorted(unread.items()):
        st.caption(f"{engine} can't open {', '.join(sorted(copies))}, so that isn't checked. The Overview's technical details say why.")
    _earlier(table, past)


def _explain(results: list[tuple[str, str, str]]) -> None:
    """What was wrong, in full, from (key, status, message). Copies with the same message are named together."""
    wrong = {}
    for key, status, message in results:
        if status != MATCHED:
            wrong.setdefault(message, []).append(target_label(key))
    for message, copies in wrong.items():
        st.markdown(f"**{', '.join(copies)}**")
        st.code(message, language=None, wrap_lines=True)          # as code: it can hold text from the table


def _with_example(check: Check, key: str, message: str) -> str:
    """The message, with example rows if this check was just made."""
    made, examples = st.session_state.get(EXAMPLES_KEY, (None, {}))
    return f"{message} {examples.get(key, '')}".rstrip() if made == check.id else message


def _earlier(table: str, past: list[Check]) -> None:
    """Every saved check of the table."""
    if not past:
        return
    st.subheader("All checks")
    page = st.session_state.setdefault(PAGE_KEY, 0)
    shown = past[page * PER_PAGE:(page + 1) * PER_PAGE]
    clicked = table_with_button([{"checked at": local_time(c.checked_at), "result": TEXT[c.status],
                                  "copies identical": f"{c.matched} of {len(c.results)}", "took": f"{c.seconds:.1f} s"}
                                 for c in shown], "Details", key="earlier_checks")
    if clicked is not None:
        _go_to("check", table, shown[clicked].id)
        st.rerun()
    page_buttons(PAGE_KEY, more=len(past) > (page + 1) * PER_PAGE)


def _one_check(settings: Settings, table: str, check_id: int) -> None:
    """One earlier check, copy by copy."""
    st.button("All checks", icon=":material/arrow_back:", on_click=_go_to, args=("table", table))
    check = next((c for c in checks.history(settings.warehouse, table) if c.id == check_id), None)
    if check is None:
        st.info("This check is no longer kept.")
        return
    st.subheader(plain(table))
    st.caption(local_time(check.checked_at))
    figures({"Result": TEXT[check.status], "Copies identical": f"{check.matched} / {len(check.results)}",
             "Took": f"{check.seconds:.1f} s"})
    st.dataframe(pd.DataFrame([{"copy": target_label(r["key"]), "result": TEXT[r["status"]],
                                "destination": r.get("location") or "—",
                                "details": r["message"]} for r in check.results]),
                 hide_index=True, width="stretch", column_config=NARROW_FOLDERS)
    _explain([(r["key"], r["status"], _with_example(check, r["key"], r["message"])) for r in check.results])
    if check.position:
        with st.expander("Technical details"):
            st.markdown(f"**Position in {sources.LABELS[settings.kind]}'s log:** `{check.position}`  \n**Iceberg version:** `{check.version}`")
