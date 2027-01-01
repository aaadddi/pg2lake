"""The form on the Convert page that makes new copies: tables, formats, folder and layout."""

from pathlib import Path

import streamlit as st

from ... import sources
from ...connection.config import Settings, redact
from ...copies import layout
from ...copies.catalog import is_s3
from ...copies.destination import check_unused, formats_for, last_folder, resolve
from ...copies.export import export_table
from ...copies.formats import FORMATS, writable
from ...copies.tableformats import TABLE_FORMATS
from ...formatting import counted, human
from ..parts.folder_picker import folder_input
from ..parts.s3_login import s3_login

FOLDER_KEY = "convert_folder"
REMEMBERED_KEY = "convert_folder_remembered"      # Streamlit forgets a field's value when its page is left


def render(settings: Settings, source_tables: list[str]) -> bool:
    """Draw the form and convert when asked. Returns whether copies were made. Not an st.form, because the
    folder browser needs buttons of its own."""
    left, right = st.columns(2)
    tables = left.multiselect("Tables", source_tables, default=source_tables[:1])
    formats = right.multiselect("Formats", writable(), default=writable(), format_func=lambda f: FORMATS[f].label)
    folder = _folder(settings, tables, formats)
    left, right = st.columns(2)
    size = left.text_input("Target file size", "", placeholder="256MB")
    sort_by = right.text_input("Sort by (comma-separated columns, optional)", "")
    for table in tables if "parquet" in formats else []:
        columns = [c for c, _ in sources.columns(settings, table)]
        wanted = [c.strip() for c in sort_by.split(",") if c.strip() in columns] or None
        if note := layout.choose(settings, table, "parquet", columns, size.strip() or None, sort_by=wanted).note:
            st.caption(f"`{table}` in Parquet {note}.")
    ready = bool(tables and formats and folder)
    if not st.button("Convert", type="primary", disabled=not ready, key="convert_start"):
        return False
    _convert(settings, [(t, f) for t in tables for f in formats_for(str(folder), formats)[0]], folder, size, sort_by)
    return True


def _folder(settings: Settings, tables: list[str], formats: list[str]) -> Path | str | None:
    """The folder field, with where the copies will go. None if they can't go there."""
    if FOLDER_KEY not in st.session_state:
        st.session_state[FOLDER_KEY] = st.session_state.get(REMEMBERED_KEY) or str(last_folder(settings))
    typed = folder_input("Folder", FOLDER_KEY, help="On the computer pg2lake runs on, or in S3: s3://bucket/folder.")
    st.session_state[REMEMBERED_KEY] = typed
    try:
        folder = resolve(settings, typed)
        if is_s3(folder):              # it is checked when converting: asking S3 on every click would be slow
            _, cannot = formats_for(folder, formats)
            st.caption(f"Copies go to `{folder}/<format>/<table>`."
                       + "".join(f" {FORMATS[f].label} is left out: it can't be kept in S3." for f in cannot))
            s3_login("convert_s3_login")
            return folder if len(cannot) < len(formats) else None
        for table in tables:
            for fmt in formats:
                check_unused(settings, folder, table, fmt)
    except ValueError as error:
        st.error(str(error))
        return None
    st.caption(f"Copies go to `{folder}/<format>/<table>`" + ("." if folder.exists() else ". The folder will be created."))
    return folder


def _convert(settings: Settings, jobs: list[tuple[str, str]], folder: Path | str, size: str, sort_by: str) -> None:
    """Make each (table, format) copy and say how it went. One failure doesn't stop the others."""
    bar = st.progress(0.0)
    for i, (table, fmt) in enumerate(jobs):
        label = FORMATS[fmt].label
        bar.progress(i / len(jobs), text=f"{table} → {label}…")
        try:
            columns = {c for c, _ in sources.columns(settings, table)}
            sort_columns = [c.strip() for c in sort_by.split(",") if c.strip() in columns] or None
            made = export_table(settings, table, fmt=fmt, target_file_size=size.strip() or None, sort_by=sort_columns, folder=str(folder))
            st.write(f"✓ {table} → {label}: {made.rows:,} rows, {counted(made.files, 'file')}, {human(made.bytes)} "
                     f"in {made.seconds:.1f}s"
                     + (f". Registered {' and '.join(TABLE_FORMATS[t] for t in made.registered)} again" if made.registered else ""))
            if made.left_as_is:
                st.caption(f"{' and '.join(TABLE_FORMATS[t] for t in made.left_as_is)} can't be made from a copy in S3 yet, so "
                           "they weren't updated.")
            for table_format, why in made.not_registered.items():
                st.error(f"{table} couldn't be registered as {TABLE_FORMATS[table_format]} again: {why}")
        except Exception as error:
            st.error(f"{table} → {label}: {redact(str(error), settings.dsn, settings.kind)}")
    bar.empty()
