"""The Tables page: every table, one table with its columns, rows, query and copies, and one copy with its files, rows
and download. The query part is in table_query.py."""

from typing import Callable

import pandas as pd
import streamlit as st

from ... import sources
from ...connection.config import Settings, redact
from ...connection.connections import connection_id
from ...copies import details
from ...copies.catalog import is_s3
from ...copies.details import Copy
from ...copies.tableformats import register
from ...formatting import counted, human, plain
from ...sources import Column
from ...sources import query as source_query
from ..parts.s3_login import show_s3_error
from ..parts.utils import PAGE_VIEW_KEY, figures, show_error, table_with_button
from . import table_query

PREVIEW_ROWS = 100
DOWNLOAD_NOTES = {
    "iceberg": "The table's current rows as one Parquet file. An Iceberg folder only works where it was made, because its "
               "metadata holds full file paths.",
    "delta": "The whole Delta table, zipped.",
    "lance": "The whole Lance dataset, zipped.",
}


def render(settings: Settings, names: list[str], in_source: list[str], duck, statuses: dict[str, tuple[int, str]],
           reload_lake: Callable[[], None], open_convert: Callable[[], None]) -> None:
    """The page: every table, one table, or one copy, whichever PAGE_VIEW_KEY says.

    names        every table, also those that only have copies; `in_source` are the ones in the database
    duck         the open DuckDB engine
    statuses     {table: (number of copies, a few words)}, for the list
    reload_lake  makes the engines look at the copies again
    """
    st.title("Tables")
    if not names:
        st.info("There are no tables to show.")
        return
    table, copy_format = st.session_state.get(PAGE_VIEW_KEY) or (None, None)
    if table not in names:
        _table_list(settings, names, in_source, statuses)
        return
    found = details.list_copies(settings, table, duck, look_in_s3=False)
    opened = next((c for c in found if c.format == copy_format), None)
    if opened:
        st.button(f"Back to {plain(table)}", icon=":material/arrow_back:", on_click=_open, args=(table,))
        if not opened.looked:                 # the user opened a copy in S3: now S3 may be asked
            try:
                with st.spinner("Looking in S3…"):
                    opened = next(c for c in details.list_copies(settings, table, duck) if c.format == copy_format)
            except Exception as error:
                show_s3_error(error, settings, "table_s3_login")
                return
        _copy_details(settings, duck, opened, reload_lake)
        return
    st.button("All tables", icon=":material/arrow_back:", on_click=_open, args=(None,))
    st.subheader(plain(table))
    columns = _source_part(settings, table, len(found)) if table in in_source else None
    if columns:
        table_query.render(settings, table, columns, [c.format for c in found if c.ready], duck)
    st.subheader("Copies")
    if found:
        _copy_list(found, duck)
        return
    st.caption("This table has no copies yet.")
    if st.button("Make a copy"):
        open_convert()


def _open(table: str | None, copy_format: str | None = None) -> None:
    """Show one table, or one of its copies; None goes back to the list."""
    st.session_state[PAGE_VIEW_KEY] = (table, copy_format) if table else None


# ---------------------------------------------------------------- all tables

def _table_list(settings: Settings, names: list[str], in_source: list[str], statuses: dict) -> None:
    """Every table with its size and copies."""
    try:
        with st.spinner("Counting rows…"):
            rows = _row_counts(connection_id(settings), tuple(in_source), settings)
    except Exception as error:
        show_error(error, settings)
        rows = {}
    clicked = table_with_button([{"table": n, "rows": _rows_text(rows.get(n)), "copies": statuses.get(n, (0, ""))[0],
                                  "status": statuses.get(n, (0, ""))[1] or "—"} for n in names], "Details", key="table_list")
    if any(not exact and n is not None for n, exact in rows.values()):
        st.caption("≈ is the database's own estimate, used for large tables. Open a table to count it.")
    if clicked is not None:
        _open(names[clicked])
        st.rerun()


@st.cache_data(ttl=60, show_spinner=False)
def _row_counts(connection: str, tables: tuple[str, ...], _settings: Settings) -> dict[str, tuple[int | None, bool]]:
    """source_query.count_rows, asked at most once a minute."""
    return source_query.count_rows(_settings, list(tables))


def _rows_text(count: tuple[int | None, bool] | None) -> str:
    """A number of rows, marked if it is an estimate."""
    if count is None or count[0] is None:
        return "—"
    return f"{count[0]:,}" if count[1] else f"≈ {count[0]:,}"


# ---------------------------------------------------------------- one table in the source

@st.cache_data(ttl=60, show_spinner=False, max_entries=50)
def _look(connection: str, table: str, _settings: Settings) -> tuple:
    """A table's columns, number of rows, and first rows, kept for a minute."""
    return (sources.table_schema(_settings, table),
            source_query.count_rows(_settings, [table], quick_bytes=float("inf"))[table],
            source_query.first_rows(_settings, table, PREVIEW_ROWS))


def _source_part(settings: Settings, table: str, copy_count: int) -> list[Column] | None:
    """The table as it is in the database now: numbers, columns and rows, the last two hidden on request. Returns the
    columns, or None if the database can't be read."""
    try:
        with st.spinner("Reading the table…"):
            columns, rows, preview = _look(connection_id(settings), table, settings)
    except Exception as error:
        show_error(error, settings)
        return None
    figures({"Rows": _rows_text(rows), "Columns": f"{len(columns):,}", "Copies": f"{copy_count:,}"},
            None if rows[1] else {"Rows": "An estimate, because counting took too long"})
    with st.container(horizontal=True, vertical_alignment="center"):
        show_columns = st.toggle("Show columns", value=True, key="table_show_columns")
        show_rows = st.toggle("Show rows", value=True, key="table_show_rows")
        if st.button("Refresh", icon=":material/refresh:", type="tertiary", help="Read the table again. Otherwise at most once a minute."):
            _look.clear()
            _row_counts.clear()
            st.rerun()
    if show_columns:
        st.markdown("**Columns**")
        st.dataframe(pd.DataFrame([{"column": c.name, "type": c.type, "primary key": "yes" if c.key else "",
                                    "can be empty": "yes" if c.nullable else "no"} for c in columns]),
                     hide_index=True, width="stretch")
    if show_rows:
        st.markdown(f"**First {PREVIEW_ROWS} rows**" if rows[0] is None or rows[0] > PREVIEW_ROWS else "**All rows**")
        if preview.error:
            st.error(redact(preview.error, settings.dsn, settings.kind))
        else:
            st.dataframe(table_query.as_frame(preview.columns, preview.rows), hide_index=True, width="stretch")
    return columns


# ---------------------------------------------------------------- copies

def _copy_list(found: list[Copy], duck) -> None:
    """One row per copy. Those in S3 are looked at once they are opened."""
    clicked = table_with_button([{"copy": c.label, "kept": "in S3" if is_s3(c.path) else "on this computer",
                                  "status": _status(c, duck), "data files": f"{len(c.files):,}" if c.looked else "—",
                                  "size": human(c.bytes) if c.looked else "—"} for c in found], "Details", key="copy_list")
    if clicked is not None:
        _open(found[clicked].table, found[clicked].format)
        st.rerun()


def _status(copy: Copy, duck) -> str:
    """Can it be used? In a few words, for the list."""
    if (copy.format, copy.table) in duck.waiting:
        return "not opened yet"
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
            st.dataframe(details.preview(duck, copy), hide_index=True, width="stretch")
        except Exception as error:
            show_s3_error(error, settings, "preview_s3_login")
    with st.expander(f"{counted(len(copy.files), 'data file')}, {human(copy.bytes)}"):
        st.dataframe(pd.DataFrame([{"file": str(path), "size": human(size)} for path, size in copy.files]), hide_index=True,
                     width="stretch")


def _download(duck, copy: Copy) -> None:
    """The download button, with what will be in the file."""
    if copy.bytes > details.MAX_DOWNLOAD:
        st.caption(f"At {human(copy.bytes)} this is too big to download through the browser: copy the folder above.")
        return
    name = details.download_name(copy)
    several = "" if len(copy.files) == 1 else f"All {len(copy.files)} files, zipped."
    st.download_button(f"Download {name}", lambda: details.download(duck, copy), file_name=name, on_click="ignore",
                       icon=":material/download:", type="primary", key=f"download_{copy.table}_{copy.format}",
                       help=DOWNLOAD_NOTES.get(copy.format.partition("@")[0], several) or None)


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
