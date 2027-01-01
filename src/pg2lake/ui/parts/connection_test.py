"""The result of testing a connection (sources/connection_check.py): one line for each group, then how to add what is missing."""

import pandas as pd
import streamlit as st

from ...connection.config import Settings, redact
from ...formatting import counted, escaped
from ...sources import LABELS
from ...sources.changes import GROUPS, LOGIN, NETWORK, REPLICATION, TABLES
from ...sources.connection_check import Report, check_connection

OK, MISSING, WARNING, SKIPPED = (":green[:material/check_circle:]", ":red[:material/cancel:]", ":orange[:material/warning:]",
                                 ":gray[:material/remove:]")
TITLES = {TABLES: "Read tables"}


def run(settings: Settings, password: str = "") -> None:
    """Test it and show the result. Nothing is saved."""
    def safe(text: str) -> str:
        """A text for the page, without the password, or an option of the command line that means nothing here."""
        text = redact(text, settings.dsn, settings.kind).replace(". Or name a publication that an administrator made (--publication)", "")
        text = text.replace(" (--publication)", "")
        return text.replace(password, "•••") if len(password) >= 4 else text

    try:
        with st.spinner("Testing the connection…"):
            report = check_connection(settings)
    except Exception as error:
        st.error(escaped(safe(str(error))))
        return
    with st.container(border=True):
        for group in GROUPS:
            icon, texts = _line(report, group)
            title = f"{icon} **{TITLES.get(group, group)}**"
            st.markdown(f"{title} — {escaped(safe(texts[0]))}" if len(texts) == 1 else
                        "\n".join([title, *(f"- {escaped(safe(text))}" for text in texts)]))
        _summary(report)
        _details(settings, report, safe)


def _line(report: Report, group: str) -> tuple[str, list[str]]:
    """(icon, texts) for one group. Replication only warns, because copying a table once doesn't need it."""
    checks = report.of(group)
    failed = [c for c in checks if not c.ok]
    if not checks or any(c.skipped for c in checks):
        return SKIPPED, [next((c.detail for c in checks), "not checked")]
    if failed:
        texts = [c.detail if group in (NETWORK, LOGIN, TABLES) else f"{c.name}: {c.detail}" for c in failed]
        return WARNING if group == REPLICATION or (group == TABLES and report.empty) else MISSING, texts
    if group == TABLES:
        return OK, [f"{counted(report.tables, 'table')} can be read" + (f", {len(report.unreadable)} can't" if report.unreadable else "")]
    if group == REPLICATION and report.empty:
        return OK, ["the server is ready for it"]
    if group == REPLICATION:
        ready = report.tables - len(report.refused)
        return OK if ready else WARNING, [f"{ready} of {counted(report.tables, 'table')} can be replicated"]
    return OK, [f"{c.name.removesuffix(' version')} {c.detail}" if c.name.endswith(" version") else c.detail for c in checks]


def _summary(report: Report) -> None:
    """What this connection can be used for."""
    if report.can_replicate:
        st.success("Ready to copy tables and to replicate them")
    elif report.can_copy:
        st.warning("Ready to copy tables once. Keeping the copies up to date with replication needs the changes above.")
    elif report.empty:
        st.info("Connected, but there are no tables to copy yet")
    elif not report.tables:
        st.error("This connection can't be used yet")
    else:
        st.error("Some tables can't be copied completely yet")
    if report.publication and report.can_replicate:
        st.caption(f"This user can't publish tables itself, so replication has to use the publication {escaped(report.publication)}. The "
                   "setup page can't choose one yet: for now, use `pg2lake cdc init` with `--publication`.")


def _details(settings: Settings, report: Report, safe) -> None:
    """The SQL for an administrator, the tables that can't be replicated, and warnings."""
    if report.sql:
        with st.expander("SQL for an administrator", expanded=True):
            st.caption(f"Run this in {LABELS[settings.kind]}, then test again. pg2lake never runs it. It covers "
                       "every table that was tested: leave out those you don't need.")
            st.code("\n".join(report.sql), language="sql", wrap_lines=True)
    if report.unreadable:
        with st.expander(f"{counted(len(report.unreadable), 'table')} can't be read by this user"):
            st.caption("They are left out of this test. To use them too, an administrator can GRANT SELECT on them.")
            st.dataframe(pd.DataFrame({"table": report.unreadable}), hide_index=True, width="stretch")
    if report.refused:
        with st.expander(f"{counted(len(report.refused), 'table')} can't be replicated yet"):
            st.dataframe(pd.DataFrame([{"table": t, "why": safe(why)} for t, why in report.refused.items()]), hide_index=True, width="stretch")
    if warnings := [c for c in report.checks if c.warning]:
        with st.expander(f"Good to know ({len(warnings)})"):
            for check in warnings:
                st.markdown(f"**{escaped(check.name)}:** {escaped(safe(check.warning))}")
