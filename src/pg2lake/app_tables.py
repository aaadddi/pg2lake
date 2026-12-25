"""The Tables page: one table's copies as a list, and one copy with its files, rows and download."""

from typing import Callable

import pandas as pd
import streamlit as st

from . import copies
from .catalog import is_s3
from .app_utils import PAGE_VIEW_KEY, figures, show_error, table_with_button
from .cli import human
from .config import Settings
from .copies import Copy
from .formatting import counted
from .tableformats import register

TABLE_KEY = "table_pick"
DOWNLOAD_NOTES = {
    "iceberg": "The table's current rows as one Parquet file. An Iceberg folder only works where it was made, because its "
               "metadata holds full file paths.",
    "delta": "The whole Delta table, zipped.",
    "lance": "The whole Lance dataset, zipped.",
}


def render(settings: Settings, names: list[str], duck, reload_lake: Callable[[], None],
           open_convert: Callable[[], None]) -> None:
    """The page. `duck` is the open DuckDB engine; `reload_lake` makes the engines look at the copies again."""
    st.title("Tables")
    if not names:
        st.info("There are no tables to show.")
        return
    if st.session_state.get(TABLE_KEY) not in names:
        st.session_state[TABLE_KEY] = names[0]
    table = st.selectbox("Table", names, key=TABLE_KEY, on_change=_open, args=(None,))
    found = copies.list_copies(settings, table, duck)
    if not found:
        st.info("This table has no copies yet.")
        if st.button("Make a copy", type="primary"):
            open_convert()
        return
    opened = next((c for c in found if c.format == st.session_state.get(PAGE_VIEW_KEY)), None)
    if opened:
        st.button("All copies", icon=":material/arrow_back:", on_click=_open, args=(None,))
        _copy_details(settings, duck, opened, reload_lake)
    else:
        _copy_list(found)


def _open(copy_format: str | None) -> None:
    """Show one copy; None goes back to the list."""
    st.session_state[PAGE_VIEW_KEY] = copy_format


def _copy_list(found: list[Copy]) -> None:
    """Totals, and one row per copy."""
    outdated = sum(not c.ready for c in found)
    figures({"Copies": f"{len(found):,}", "Ready to use": f"{len(found) - outdated:,}", "Need an update": f"{outdated:,}"})
    clicked = table_with_button([{"copy": c.label, "status": _status(c), "data files": len(c.files), "size": human(c.bytes)}
                                 for c in found], "Details", key="copy_list")
    if clicked is not None:
        _open(found[clicked].format)
        st.rerun()


def _status(copy: Copy) -> str:
    """Can it be used? In a few words, for the list."""
    if copy.ready:
        return "ready"
    return "needs an update" if copy.detail else "not loaded yet"


def _copy_details(settings: Settings, duck, copy: Copy, reload_lake: Callable[[], None]) -> None:
    """Where a copy is, what is wrong with it if anything, its download, and its files and rows on demand."""
    st.subheader(copy.label)
    if not copy.ready:
        _explain(settings, copy, reload_lake)
    st.caption("Where it is in S3" if is_s3(copy.path) else "Where it is on this computer")
    st.code(str(copy.path), language=None, wrap_lines=True)
    if copy.files and not is_s3(copy.path) and not copy.files[0][0].is_relative_to(copy.path):
        st.caption(f"This folder holds the {copy.label} metadata. The rows are in the Parquet copy's files: "
                   f"`{copy.files[0][0].parent}`")
    if not copy.ready:
        return
    _download(duck, copy)
    if st.toggle("Show the first 100 rows", key=f"rows_{copy.table}_{copy.format}"):
        try:
            st.dataframe(copies.preview(duck, copy), hide_index=True, width="stretch")
        except Exception as error:
            show_error(error, settings)
    with st.expander(f"{counted(len(copy.files), 'data file')}, {human(copy.bytes)}"):
        st.dataframe(pd.DataFrame([{"file": str(path), "size": human(size)} for path, size in copy.files]), hide_index=True,
                     width="stretch")


def _download(duck, copy: Copy) -> None:
    """The download button, with what will be in the file."""
    if copy.bytes > copies.MAX_DOWNLOAD:
        st.caption(f"At {human(copy.bytes)} this is too big to download through the browser: copy the folder above.")
        return
    name = copies.download_name(copy)
    several = "" if len(copy.files) == 1 else f"All {len(copy.files)} files, zipped."
    st.download_button(f"Download {name}", lambda: copies.download(duck, copy), file_name=name, on_click="ignore",
                       icon=":material/download:", type="primary", key=f"download_{copy.table}_{copy.format}",
                       help=DOWNLOAD_NOTES.get(copy.format, several) or None)


def _explain(settings: Settings, copy: Copy, reload_lake: Callable[[], None]) -> None:
    """What is wrong with a copy, in plain words, next to the button that fixes it."""
    with st.container(border=True):
        if not copy.detail:
            st.markdown(f"**This {copy.label} copy was made after the page loaded.**")
            if st.button("Load it", type="primary"):
                reload_lake()
                st.rerun()
            return
        st.markdown(f"**The {copy.label} copy needs an update.**")
        if not copy.fixable:
            st.markdown(f"It can't be used right now: {copy.detail}")
            return
        st.markdown(f"It no longer fits the Parquet files it is built on, usually because `{copy.table}` was converted "
                    "again. Update it before relying on query results from it.")
        if st.button(f"Update {copy.label}", type="primary", help=f"Details: {copy.detail}"):
            try:
                with st.spinner("Updating…"):
                    register(settings, copy.table, copy.format)
            except Exception as error:
                show_error(error, settings)
                return
            reload_lake()
            st.rerun()
        st.caption("Takes a moment and copies no data: it points the table at the current Parquet files.")
