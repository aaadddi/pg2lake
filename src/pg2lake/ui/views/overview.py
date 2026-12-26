"""The Overview page: the connection at a glance, and where to go."""

import streamlit as st

from ... import sources
from ...connection import config
from ...connection.config import describe
from ...formatting import plain
from ..parts.state import State, reload_lake
from ..parts.utils import figures
from . import home


def render(state: State, actions: list[tuple]) -> None:
    """The connection at a glance: counts, and a card for each page in `actions` [(page, what it does)]."""
    settings, source_tables, source_error = state.settings, state.source_tables, state.source_error
    engines, targets, problems, lake_error = state.engines, state.targets, state.problems, state.lake_error
    label = sources.LABELS[settings.kind]
    st.title("Overview")
    st.caption(f"{plain(home.name_of(settings))} · {label} · `{describe(settings)}` · {home.SCHEMA_LABEL[settings.kind].lower()} `{settings.schema}`")
    if source_error:
        st.error(f"{label} can't be reached: {config.redact(str(source_error), settings.dsn, settings.kind)}")
    if lake_error:
        st.error(f"The copies can't be opened: {lake_error}")

    pipeline = home.replicated(settings)
    figures({f"Tables in {label}": f"{len(source_tables):,}" if not source_error else "—",
             "Tables copied": f"{len({t for ts in targets.values() for t in ts}):,}",
             "Tables replicated": f"{len(pipeline):,}"})

    st.subheader("What do you want to do?")
    for row in (actions[i:i + 3] for i in range(0, len(actions), 3)):
        for col, (page, text) in zip(st.columns(3), row):
            with col.container(border=True, height="stretch"):
                st.markdown(f"**{page.title}**")
                st.caption(text)
                if st.button("Open", key=f"open_{page.title}", icon=page.icon, width="stretch"):
                    st.switch_page(page)

    with st.expander("Technical details"):
        st.markdown(f"**Copies in:** `{settings.home}`")
        if engines:
            st.markdown("**Engines:** " + ", ".join(e.label for e in engines.values()))
        if engines and "spark" not in engines:
            st.caption("Spark is off (optional): see docs/engines.md to start it, then Reload datasets.")
        for name, reasons in problems.items():
            for why, labels in reasons.items():
                st.caption(f"`{name}` isn't used by {', '.join(labels)}: {why}")
        st.button("Reload datasets", on_click=reload_lake, help="After converting or registering from the command line")
