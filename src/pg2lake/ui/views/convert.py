"""The Convert page: make copies, see them per format, and register them as Iceberg or Delta."""

from collections.abc import Callable

import altair as alt
import pandas as pd
import streamlit as st

from ... import sources
from ...copies import catalog, destination
from ...copies.formats import FORMATS, TYPE_CHANGES
from ...formatting import human
from ...query.runner import read_via
from ..parts.charts import main_color
from ..parts.state import State, reload_lake
from ..parts.utils import table_with_more
from . import convert_form


def render(state: State, open_verify: Callable[[], None]) -> None:
    """Make copies, and register them as Iceberg or Delta."""
    settings, source_tables, targets = state.settings, state.source_tables, state.targets
    st.title("Convert")
    with st.expander(f"Convert a {sources.LABELS[settings.kind]} table", expanded=not targets):
        if convert_form.render(settings, source_tables):
            reload_lake()
            st.button("Show the new datasets")
    for folder, names in destination.missing_copies(settings).items():
        st.caption(f"Copies of {', '.join(names)} in `{folder}` can't be found. If that folder is on a disk that isn't "
                   "connected, connect it and reload the page. Converting again makes new copies.")

    changed = {c.source_table: c.options["conversions"] for c in catalog.current(settings.warehouse)
               if c.options.get("conversions")}
    conversions = catalog.current(settings.warehouse)
    tables = sorted({c.source_table for c in conversions} | set(targets.get("iceberg", [])))
    if not tables:
        st.info("Nothing converted yet.")
        return
    biggest = max(conversions, key=lambda c: c.rows).source_table if conversions else tables[0]
    table = st.selectbox("Table", tables, index=tables.index(biggest))
    source_stats = sources.table_stats(settings, table) if table in source_tables else None

    source_label = sources.LABELS[settings.kind]
    rows = []
    if source_stats:
        rows.append({"format": f"{source_label} (heap + indexes)", "layout": "row-based", "read via": source_label,
                     "rows": source_stats["rows_estimate"], "data files": None, "data": source_stats["total_bytes"],
                     "avg file": None, "metadata files": None, "metadata": None, "write s": None,
                     "smaller than source": 1.0, "options": ""})
    for c in conversions:
        if c.source_table != table:
            continue
        f = FORMATS[c.format]
        opts = [f"target {c.options.get('target_file_size')}"]
        if c.options.get("sort_by"):
            opts.append("sorted by " + ", ".join(c.options["sort_by"]))
        if c.options.get("partition_by"):
            opts.append(f"{c.options['transform']}({c.options['partition_by']})")
        rows.append({"format": f.label, "layout": f.layout, "read via": read_via(c.format), "rows": c.rows,
                     "data files": c.data_files, "data": c.data_bytes,
                     "avg file": c.data_bytes / max(c.data_files, 1),
                     "metadata files": c.metadata_files, "metadata": c.metadata_bytes,
                     "write s": c.write_seconds,
                     "smaller than source": source_stats["total_bytes"] / c.data_bytes if source_stats else None,
                     "options": ", ".join(opts)})
    fdf = pd.DataFrame(rows)
    shown = fdf.copy()
    for col in ["data", "avg file", "metadata"]:
        shown[col] = shown[col].map(lambda v: human(v) if pd.notna(v) else "—")
    for col in ["data files", "metadata files"]:
        shown[col] = shown[col].astype("Int64")  # blank instead of "None" for the source row
    main = ["format", "rows", "data files", "data", "smaller than source", "write s"]
    table_with_more(shown, main, key="convert_columns", column_config={
        "rows": st.column_config.NumberColumn(format="localized",
                                              help=f"{source_label}: row estimate from its own statistics"),
        "write s": st.column_config.NumberColumn(format="%.1f"),
        "smaller than source": st.column_config.NumberColumn(format="%.1f×"),
    })

    with st.expander("Size and write time"):
        chart_df = fdf.assign(MB=fdf["data"] / (1024 * 1024), meta_KB=fdf["metadata"] / 1024)
        a, b = st.columns(2)
        with a:
            st.markdown("**Size on disk (MB)**")
            st.altair_chart(alt.Chart(chart_df).mark_bar(color=main_color()).encode(
                y=alt.Y("format:N", sort="x", title=None), x=alt.X("MB:Q"),
                tooltip=["format", alt.Tooltip("MB:Q", format=",.1f")]).properties(height=260), width="stretch")
        with b:
            st.markdown(f"**Write time from {source_label} (s)**")
            wt = chart_df.dropna(subset=["write s"])
            st.altair_chart(alt.Chart(wt).mark_bar(color=main_color()).encode(
                y=alt.Y("format:N", sort="x", title=None), x=alt.X("write s:Q"),
                tooltip=["format", alt.Tooltip("write s:Q", format=",.1f")]).properties(height=260), width="stretch")
            st.caption("Avro is written by fastavro one row at a time in Python, so its time measures that writer.")

    st.subheader("Table formats")
    st.caption("Iceberg and Delta use the Parquet copy's files: registering copies no data. Converting to Parquet "
               "again registers them again.")
    from ...copies.tableformats import TABLE_FORMATS, register, repaired_table, status

    has_parquet = any(c.source_table == table and c.format == "parquet" for c in conversions)
    tf_rows, statuses = [], {}
    for tf, label in TABLE_FORMATS.items():
        stt = statuses[tf] = status(settings, table, tf, ask_s3=False)
        tf_rows.append({"table format": label, "state": stt.state,
                        "data files": stt.data_files or None,
                        "metadata files": stt.metadata_files or None,
                        "metadata": human(stt.metadata_bytes) if stt.metadata_bytes else "—",
                        "versions": stt.versions, "register s": stt.register_seconds, "detail": stt.detail})
    tdf = pd.DataFrame(tf_rows)
    for col in ["data files", "metadata files", "versions"]:
        tdf[col] = tdf[col].astype("Int64")
    tdf["register s"] = pd.to_numeric(tdf["register s"])  # None → blank
    table_with_more(tdf, ["table format", "state", "data files", "versions"], key="table_format_columns",
                    column_config={"register s": st.column_config.NumberColumn(format="%.2f")})
    repaired = repaired_table(settings, table) is not None
    if repaired:
        st.caption("The doctor repaired the Iceberg table, so it has files of its own. Going back to the Parquet copy's files "
                   "deletes those.")
    cols = st.columns(len(["iceberg", "delta"]) + 1)
    for col, tf in zip(cols, ["iceberg", "delta"]):
        verb = "Register" if statuses[tf].state == "not registered" else "Re-register"
        back = repaired and tf == "iceberg"
        if col.button("Go back to the Parquet files" if back else f"{verb} as {TABLE_FORMATS[tf]}", key=f"reg_{tf}", disabled=not has_parquet,
                      help=None if has_parquet else "Convert this table to Parquet first"):
            try:
                with st.spinner(f"Registering {table} as {TABLE_FORMATS[tf]}…"):
                    r = register(settings, table, tf, replace=back)
                st.toast(f"✓ {table} registered as {TABLE_FORMATS[tf]} in {r.register_seconds:.2f}s")
                reload_lake()
                st.rerun()
            except Exception as e:
                st.error(f"{TABLE_FORMATS[tf]}: {e}")
    if statuses["delta"].ok:
        st.caption("Note: delta-rs records no min/max stats for text columns, so Delta can't skip files "
                   "on string filters; Iceberg can.")

    if st.button("Check the copies", icon=":material/fact_check:", help="Opens the Verify page"):
        open_verify()

    with st.expander("Type changes"):
        if changed.get(table):
            st.markdown(f"`{table}` is stored differently from {source_label}, because not every format has the type: "
                        + "; ".join(f"`{c}` {note}" for c, note in changed[table].items()))
        st.markdown("Values are identical in every format, but some types come back different:")
        for fmt, changes in TYPE_CHANGES.items():
            st.markdown(f"- **{FORMATS[fmt].label}:** " + "; ".join(f"`{a}` → `{b}`" for a, b in changes.items()))
