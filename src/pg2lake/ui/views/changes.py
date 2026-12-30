"""The Changes page: a summary of what changed. The single changes open on a click.

  changes.py          totals, a chart over time, and a table of tables
  change_list.py      the changes themselves, with filters
  change_details.py   one change: old and new values, and its log entry
"""

from datetime import datetime

import altair as alt
import pandas as pd
import streamlit as st

from ...cdc import change_log, history
from ...cdc.change_log import Change
from ...connection.config import Settings
from ...formatting import PERIODS, period_start, time_ago
from ..parts import copied_again
from ..parts.charts import series_colors
from ..parts.replication_picker import choose
from ..parts.utils import PAGE_VIEW_KEY, figures, table_with_button
from . import change_list
from .change_details import LABELS

LIST = "list"
REQUEST_KEY = "changes_request"
BAR_WIDTHS = ["1min", "5min", "15min", "1h", "6h", "1D", "7D"]
MOST_BARS = 40


def render(settings: Settings) -> None:
    """The summary, or the list if it was opened."""
    st.title("Changes")
    settings = choose(settings)
    copied_again.note(settings)
    tables = sorted({f.table for f in history.change_files(settings.warehouse)})
    if not tables:
        st.info("No changes have been captured yet. They appear here after a snapshot finds some.")
        return
    if (filters := st.session_state.pop(REQUEST_KEY, None)) is not None:
        change_list.set_filters(**filters)
        st.session_state[PAGE_VIEW_KEY] = LIST
    if st.session_state.get(PAGE_VIEW_KEY) == LIST:
        st.button("Summary", icon=":material/arrow_back:", on_click=_close_list)
        change_list.render(settings, tables, _open_row)
    else:
        _summary(settings)


def open_list(**filters) -> None:
    """Show the list, limited by these filters (keys of change_list.NO_FILTERS), the next time the page runs."""
    st.session_state[REQUEST_KEY] = filters


def _open_row(change: Change) -> None:
    """List every change of one row."""
    open_list(changes_table=change.table, changes_key=next(iter(change.key.values())))


def _close_list() -> None:
    """Go back to the summary."""
    st.session_state[PAGE_VIEW_KEY] = None


def _summary(settings: Settings) -> None:
    """Totals, the chart, and the tables."""
    period = st.segmented_control("Period", list(PERIODS), default="All", required=True, key="changes_summary_period",
                                  label_visibility="collapsed")
    start = period_start(period)
    counts = pd.DataFrame(change_log.count_by_minute(settings, start),
                          columns=["table", "operation", "minute", "changes", "last"])
    totals = counts.groupby("operation")["changes"].sum()
    kinds = [k for k in LABELS if k != "truncate" or k in totals]
    figures({LABELS[kind]: f"{totals.get(kind, 0):,}" for kind in kinds})
    if counts.empty:
        st.info("Nothing changed in this period.")
        return
    _chart(counts, start)
    _table_list(counts, period)


def _table_list(counts: pd.DataFrame, period: str) -> None:
    """One row per table: how much changed and when it last did. The button lists its changes."""
    names, rows = [], []
    for name, of_table in counts.groupby("table"):
        totals = of_table.groupby("operation")["changes"].sum()
        names.append(name)
        rows.append({"table": name, **{LABELS[k].lower(): int(totals.get(k, 0)) for k in LABELS if k != "truncate"},
                     "last change": time_ago(of_table["last"].max())})
    clicked = table_with_button(rows, "See changes", key="changed_tables")
    if clicked is not None:
        open_list(changes_table=names[clicked], changes_period=period)
        st.rerun()


def _chart(counts: pd.DataFrame, start: float | None) -> None:
    """Changes over time as stacked bars, in this computer's time zone."""
    zone = datetime.now().astimezone().tzinfo
    moments = pd.to_datetime(counts["minute"], unit="s", utc=True).dt.tz_convert(zone)
    now = pd.Timestamp.now(tz=zone)
    first = pd.Timestamp(start, unit="s", tz="UTC").tz_convert(zone) if start else min(moments.min(), now - pd.Timedelta("1h"))
    width = next((w for w in BAR_WIDTHS if (now - first) / pd.Timedelta(w) <= MOST_BARS), BAR_WIDTHS[-1])
    bars = counts.assign(start=moments.dt.floor(width)).groupby(["start", "operation"], as_index=False)["changes"].sum()
    # Milliseconds since 1970, for the bars and the axis alike: the browser shows those in its own time zone.
    bars["from"] = [_milliseconds(moment) for moment in bars["start"]]
    bars["to"] = bars["from"] + pd.Timedelta(width) // pd.Timedelta("1ms")
    bars["kind"] = bars["operation"].map(LABELS)
    time_format = "%H:%M" if now - first <= pd.Timedelta("1D") else "%d %b"
    shown = [k for k in LABELS if k in set(bars["operation"])]
    colors = dict(zip(LABELS, series_colors()))
    bars["edge"] = bars["to"] - (bars["to"] - bars["from"]) // 8          # a gap between neighbouring bars
    # The direction must be given: with two time columns, Vega would draw the bars sideways, with no height.
    st.altair_chart(alt.Chart(bars[["from", "to", "edge", "kind", "changes"]]).mark_bar(orient="vertical").encode(
        x=alt.X("from:T", title=None, scale=alt.Scale(domain=[_milliseconds(first.floor(width)), _milliseconds(now)]),
                axis=alt.Axis(grid=False, tickCount=6, format=time_format)),
        x2="edge:T",
        y=alt.Y("changes:Q", title=None, axis=alt.Axis(tickCount=3, format="~s", tickMinStep=1)),
        color=alt.Color("kind:N", title=None, legend=alt.Legend(orient="top") if len(shown) > 1 else None,
                        scale=alt.Scale(domain=[LABELS[k] for k in shown], range=[colors[k] for k in shown])),
        tooltip=[alt.Tooltip("kind:N", title="Change"), alt.Tooltip("changes:Q", title="Rows", format=","),
                 alt.Tooltip("from:T", title="From", format="%d %b %H:%M"),
                 alt.Tooltip("to:T", title="To", format="%d %b %H:%M")],
    ).properties(height=190), width="stretch")


def _milliseconds(moment: pd.Timestamp) -> int:
    """A time as milliseconds since 1970."""
    return int(moment.timestamp() * 1000)
