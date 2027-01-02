"""The Table maintenance page: the health of an Iceberg table, and the fixes for it."""

import altair as alt
import pandas as pd
import streamlit as st

from ...connection import workspaces
from ...connection.config import Settings
from ...copies import lakehouse
from ...copies.catalog import is_s3
from ...formatting import human, local_time
from ...maintenance import health, mergeable, repair
from ...storage import iceberg_files
from ..parts.charts import main_color
from ..parts.places import IN_S3
from ..parts.s3_login import show_s3_error
from ..parts.state import reload_lake
from ..parts.utils import figures, ms, table_with_more


def show_mergeable(settings: Settings, tbl, facts: health.TableFacts, actions: list[repair.Action], small: int) -> None:
    """The small files that the plan combines with others, one per row, oldest first. Nothing if there are none."""
    try:
        found = mergeable.of_table(tbl, facts, actions, small)
    except Exception as error:
        show_s3_error(error, settings, "mergeable_s3_login")
        return
    unknown = (f"{found.unknown:,} small files were written with an older partitioning. They are rewritten too, but what they "
               "are merged with is only known then.") if found.unknown else ""
    if not found.files:
        if unknown:
            st.caption(unknown)
        return
    with st.expander(f"Files that can be merged ({len(found.files):,})"):
        st.caption("The small files that the plan below combines with others. This can be more than the number in the check "
                   "above, which counts only the files that are too many. Applying the plan rewrites the whole table, not "
                   "only these files." + (f" {unknown}" if unknown else ""))
        frame = pd.DataFrame([{"file": f.path.rpartition("/")[2], "partition": f.partition,
                               "added": local_time(f.added) if f.added else "", "size": human(f.size), "rows": f"{f.records:,}",
                               "merged with": f.merged_with, "path": iceberg_files.plain(f.path)} for f in found.files])
        columns = [c for c in frame.columns if c != "path" and frame[c].any()]       # no dates, or no partitions: no column
        table_with_more(frame[[*columns, "path"]], columns, "mergeable")


def render(settings: Settings) -> None:
    """Health score of an Iceberg table, and the fixes for it."""
    st.title("Table maintenance")
    lake_tables = {(target, table): is_s3(place) for target, table, place in lakehouse.every_version(settings)}
    if not lake_tables:
        st.info("No Iceberg tables yet. Run `pg2lake sync lineitem`.")
        return
    st.caption("The health of each Iceberg table, and fixes for it.")
    target, t = st.selectbox("Iceberg table", sorted(lake_tables, key=lambda copy: (lake_tables[copy], copy[1], copy[0])),
                             format_func=lambda copy: copy[1] + ("" if copy[0] == "iceberg" else f" ({copy[0].partition('@')[2]})")
                             + (IN_S3 if lake_tables[copy] else ""))
    settings = workspaces.of_target(settings, target)
    if lake_tables[target, t] and not st.toggle("Examine this table in S3", key=f"maintenance_s3_{target}_{t}",
                                    help="Reads the table's metadata there, not its rows."):
        return
    with st.expander("Settings"):
        d1, d2, d3 = st.columns(3)
    retention = d1.text_input("Snapshot retention", "5d", help="snapshots older than this can be expired "
                                                                "(e.g. 5d, 12h, 0)")
    small_txt = d2.text_input("Small file under", "16MB")
    sort_key = d3.text_input("Sort key (optional)", "", help="column to judge clustering on")
    retention_s, small = health.parse_duration(retention), health.parse_size(small_txt)
    try:
        tbl = lakehouse.open_table(settings, t)
        facts = health.gather(tbl, name=t)
    except Exception as error:
        show_s3_error(error, settings, "maintenance_s3_login")
        return
    rep = health.diagnose(facts, sort_key=sort_key or None, small_file_size=small, retention_s=retention_s)

    figures({"Health score": f"{rep.score}/100", "Data files": f"{len(facts.data_files):,}",
             "Snapshots": f"{len(facts.snapshots):,}", "Need attention": f"{sum(c.status != 'ok' for c in rep.checks):,}"},
            {"Data files": f"Partitioning: {rep.overview['partitioning']}", "Need attention": "Checks below without a ✓"})
    icons = {"ok": "✓", "warn": "!", "bad": "✗"}
    st.dataframe(pd.DataFrame([{
        "": icons[c.status], "check": c.title,
        "points lost": f"{c.penalty:.1f} / {c.weight}" if c.weight else "n/a",
        "finding": c.summary} for c in rep.checks]), hide_index=True, width="stretch")
    for i, rec in enumerate(rep.recommendations, 1):
        st.markdown(f"{i}. {rec}")

    actions = repair.plan(facts, rep, retention_s=retention_s, small_file_size=small)
    show_mergeable(settings, tbl, facts, actions, small)
    st.subheader("Fix it")
    if not actions:
        st.success("Nothing to do.")
    else:
        for a_ in actions:
            st.markdown(f"- **{a_.title}**  \n  because: {a_.reason}")
        st.caption("The rewrite writes new files into the table's own folder in the warehouse, in one Iceberg "
                   "transaction. The Parquet copy in out/ (also read by the Parquet and Delta targets) is "
                   "never changed. The data is fingerprinted before and after; any difference rolls it back.")
        ok = st.checkbox(f"I understand this rewrites the Iceberg table {t}")
        if st.button("Apply", type="primary", disabled=not ok):
            with st.spinner("Rewriting and verifying…"):
                st.session_state.applied = target, repair.apply(
                    settings, t, actions, small_file_size=small, retention_s=retention_s,
                    sort_key=sort_key or None)
            reload_lake()   # engines must see the new table version
            st.rerun()

    of, done = st.session_state.get("applied", (None, None))
    if of == target and done.table == t:
        if done.rolled_back:
            st.error(f"Rolled back: the rewritten data didn't match ({done.verify_message}).")
        else:
            st.success(f"Applied in {done.seconds:.1f} s. Data identical before and after (fingerprint).")
        b, a_ = done.before, done.after
        st.dataframe(pd.DataFrame([
            {"": "score", "before": f"{b['score']}/100", "after": f"{a_['score']}/100"},
            {"": "data files", "before": f"{b['files']:,}", "after": f"{a_['files']:,}"},
            {"": "data size", "before": human(b["bytes"]), "after": human(a_["bytes"])},
            {"": "delete files", "before": b["delete_files"], "after": a_["delete_files"]},
            {"": "snapshots", "before": b["snapshots"], "after": a_["snapshots"]},
            {"": "partitioning", "before": b["partitioning"], "after": a_["partitioning"]},
            {"": "sort order", "before": b["sort_order"], "after": a_["sort_order"]},
            {"": "full scan (DuckDB)", "before": ms(b["scan_seconds"]), "after": ms(a_["scan_seconds"])},
        ]).astype(str), hide_index=True, width="stretch")
        for d in done.actions:
            st.caption(f"{d['kind']}: {d['result']}")

    past = repair.history(settings.warehouse, t)
    if past:
        with st.expander(f"Earlier fixes of {t} ({len(past)})"):
            st.dataframe(pd.DataFrame([{
                "when": local_time(r.created_at),
                "score": f"{r.before['score']} → {r.after['score']}",
                "files": f"{r.before['files']} → {r.after['files']}",
                "partitioning": f"{r.before['partitioning']} → {r.after['partitioning']}",
                "verified": "rolled back" if r.rolled_back else "✓",
                "seconds": r.seconds} for r in past]), hide_index=True, width="stretch")

    with st.expander("File sizes"):
        sizes_mb = pd.Series([f.size for f in facts.data_files]) / (1024 * 1024)
        if not sizes_mb.empty:
            bins = [0, 1, 4, 16, 64, 128, 256, float("inf")]
            labels = ["<1 MB", "1–4 MB", "4–16 MB", "16–64 MB", "64–128 MB", "128–256 MB", ">256 MB"]
            hist = pd.cut(sizes_mb, bins=bins, labels=labels, right=False).value_counts().reindex(labels)
            hist_df = pd.DataFrame({"file size": labels, "files": hist.fillna(0).astype(int).values})
            st.altair_chart(
                alt.Chart(hist_df).mark_bar(color=main_color())
                .encode(x=alt.X("file size:N", sort=labels, axis=alt.Axis(labelAngle=0)), y="files:Q")
                .properties(height=220),
                width="stretch",
            )
