"""The Storage page: disk use and number of files per format, next to the source."""

import altair as alt
import pandas as pd
import streamlit as st

from ... import sources
from ...connection.config import Settings
from ...copies import disk_use, dropped, lakehouse
from ...copies.catalog import is_s3
from ...formatting import counted, human
from ..parts.charts import main_color, series_colors
from ..parts.s3_login import s3_login, show_s3_error
from ..parts.utils import figures, table_with_more


def _old_in_s3(settings: Settings) -> None:
    """The copies in S3 in formats pg2lake no longer has, with a button to delete them now rather than at the next use of S3."""
    if said := st.session_state.pop("old_in_s3_said", None):
        st.info(said)
    if not (left := dropped.waiting_in_s3(settings)):
        return
    text, button = st.columns([4, 1], vertical_alignment="center")
    text.caption(f"{counted(left, 'old copy', 'old copies')} in S3, in formats pg2lake no longer has, will be deleted the next time you use S3 here.")
    if button.button("Delete now", key="old_in_s3_delete"):
        done = dropped.clean_s3(settings)
        dropped.take_unseen(settings)                          # said here, so not on the Overview as well
        st.session_state.old_in_s3_said = done.result() or ("" if done.problems else "They were already gone.")
        st.session_state.old_in_s3_problem = done.problems[0] if done.problems else ""
        st.rerun()
    if why := st.session_state.get("old_in_s3_problem"):       # kept, or the login below would be gone at its first click
        st.error(why)
        s3_login("storage_old_s3_login")


def render(settings: Settings) -> None:
    """Size and number of files of every copy, next to the database's."""
    st.title("Storage")
    waiting = any(is_s3(place) for _, _, place in lakehouse.every_version(settings))
    ask_s3 = waiting and st.toggle("Include replicated tables in S3", key="storage_ask_s3",
                                         help="The size of a replicated table is only known in S3, so pg2lake asks there.")
    try:
        per_table = disk_use.report(settings, ask_s3=ask_s3)
    except Exception as error:
        show_s3_error(error, settings, "storage_s3_login")
        return
    _old_in_s3(settings)
    if not per_table:
        if waiting:
            st.info("The only copies are in S3. Turn on the switch above to see their size.")
            return
        st.info("Nothing converted yet. Pick tables on the Convert page.")
        return
    names_ = list(dict.fromkeys(r["table"] for r in per_table))
    ALL = "All tables together"
    pick_t = st.selectbox("Table", [ALL, *names_] if len(names_) > 1 else names_, key="storage_table")
    missing = {}
    if pick_t == ALL:
        shown_rows, missing = disk_use.totals(settings, ask_s3)
    else:
        shown_rows = [r for r in per_table if r["table"] == pick_t]
    sdf = pd.DataFrame(shown_rows)
    copies = sdf[sdf["format"] != "postgres"]
    if copies.empty:
        st.info("No format holds every table yet. Pick one table above.")
        return
    own = copies[~copies["shares_parquet_files"]]
    own = own if not own.empty else copies
    small, big = own.loc[own["total_bytes"].idxmin()], own.loc[own["total_bytes"].idxmax()]
    most = copies.loc[copies["total_files"].idxmax()]
    pg_row = sdf[sdf["format"] == "postgres"]
    vs = small["smaller_than_postgres"]
    source_label = sources.LABELS[settings.kind]
    figures({source_label: human(pg_row["total_bytes"].iloc[0]) if len(pg_row) else "—",
             "Smallest copy": human(small["total_bytes"]), "Largest copy": human(big["total_bytes"]),
             "Most files": f"{int(most['total_files']):,}"},
            {source_label: "Table and indexes",
             "Smallest copy": small["label"] + (f", {vs:.1f}× smaller than the source" if pd.notna(vs) else ""),
             "Largest copy": big["label"], "Most files": most["label"]})

    order = sdf.sort_values("total_bytes")["label"].tolist()
    left, right = st.columns(2)
    with left:
        st.markdown("**Storage used (MB)**")
        size_df = sdf.assign(MB=sdf["total_bytes"] / 2**20, size=sdf["total_bytes"].map(human))
        bars = alt.Chart(size_df).encode(
            y=alt.Y("label:N", sort=order, title=None, axis=alt.Axis(labelLimit=220)),
            # Room at the right for the longest bar's label.
            x=alt.X("MB:Q", title=None, scale=alt.Scale(domainMax=size_df["MB"].max() * 1.35)), tooltip=["label", "size"])
        st.altair_chart((bars.mark_bar(color=main_color()) + bars.mark_text(align="left", dx=4, color="#888").encode(
            text="size:N")).properties(height=32 * len(order) + 30), width="stretch")
    with right:
        st.markdown("**Files generated**")
        files = copies.melt(id_vars=["label"], value_vars=["data_files", "metadata_files"],
                            var_name="kind", value_name="files")
        files["kind"] = files["kind"].map({"data_files": "data", "metadata_files": "metadata"})
        st.altair_chart(alt.Chart(files).mark_bar().encode(
            y=alt.Y("label:N", sort=order, title=None, axis=alt.Axis(labelLimit=220)),
            x=alt.X("files:Q", title=None, axis=alt.Axis(tickMinStep=1)),
            color=alt.Color("kind:N", title=None, legend=alt.Legend(orient="top"),
                            scale=alt.Scale(domain=["data", "metadata"], range=series_colors()[:2])),
            tooltip=["label", "kind", "files"]).properties(height=32 * len(copies) + 100), width="stretch")

    table_df = pd.DataFrame({
        "format": sdf["label"] + sdf["shares_parquet_files"].map({True: " *", False: ""}),
        "total size": sdf["total_bytes"].map(human),
        "× smaller than source": sdf["smaller_than_postgres"],
        "data files": sdf["data_files"].astype("Int64"),
        "metadata files": sdf["metadata_files"].astype("Int64"),
        "avg data file": sdf["avg_file_bytes"].map(lambda v: human(v) if pd.notna(v) else "—"),
        "metadata size": sdf["metadata_bytes"].map(lambda v: human(v) if pd.notna(v) else "—"),
        "write s": sdf["write_seconds"], "layout": sdf["options"]})
    main = ["format", "total size", "× smaller than source", "data files", "metadata files"]
    table_with_more(table_df, main, key="storage_table_columns", column_config={
        "× smaller than source": st.column_config.NumberColumn(format="%.1f×"),
        "write s": st.column_config.NumberColumn(format="%.2f")})
    with st.expander("About these numbers"):
        if sdf["shares_parquet_files"].any():
            st.caption("\\* Iceberg and Delta use the Parquet copy's data files. Keeping them next to Parquet "
                       "adds only their metadata, not another full copy.")
        for label, lacks in missing.items():
            st.caption(f"Not in the total: {label} (no copy of {', '.join(lacks)}).")
        st.caption("Files roll over at the target size (256 MB by default), and partitioning adds at least one "
                   "file per partition. The source database has no file count: its files don't map to "
                   "open-format files. CLI: `pg2lake storage`.")
    st.download_button("Download storage.csv", pd.DataFrame(per_table).to_csv(index=False), "storage.csv", "text/csv", icon=":material/download:")
