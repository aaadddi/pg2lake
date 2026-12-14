"""pg2lake interface: the same SQL on Postgres and on every engine x converted copy.

Run with:  uv run pg2lake ui

Streamlit reruns this whole script on every click, top to bottom. Expensive objects (the
engines, with their views over every copy) are built once by the cached lake_engines() and
rebuilt only when "Reload datasets" bumps the generation number. Results of the last run are
kept in st.session_state so they survive reruns.

Layout: sidebar (Postgres status, engines, runs settings), then three tabs:
  Query           run SQL on every engine x target, compare timings and results
  Formats         convert, see per-format files and sizes, register Iceberg/Delta, verify
  Iceberg layout  how each Iceberg table is split into files
"""

import re

import altair as alt
import pandas as pd
import streamlit as st

from pg2lake import catalog, lakehouse, pg
from pg2lake.cli import human
from pg2lake.config import get_settings
from pg2lake.formats import FORMATS, TYPE_CHANGES
from pg2lake.presets import PRESETS
from pg2lake.engines import ENGINE_LABELS, available, open_engines
from pg2lake.runner import all_keys, read_via, run_all, split_key, target_label, unsupported_keys, verify_all

st.set_page_config(page_title="pg2lake: Postgres vs every format", page_icon="🦆", layout="wide")
settings = get_settings()

if "lake_generation" not in st.session_state:
    st.session_state.lake_generation = 0

# Display order of targets: table formats first, then file formats in FORMATS order.
TARGET_ORDER = ["iceberg", "delta", *FORMATS]


@st.cache_resource
def lake_engines(generation: int):
    """Every installed engine (DuckDB, ClickHouse via chDB), each with views over every copy it can read."""
    return open_engines(settings, available())


def reload_lake():
    """Bump the generation number, so lake_engines() builds fresh engines on the next rerun."""
    st.session_state.lake_generation += 1


def ms(seconds: float | None) -> str:
    """Seconds as "12.3 ms", or "1.2 s" from 10 seconds up."""
    if seconds is None:
        return "—"
    return f"{seconds * 1000:,.1f} ms" if seconds < 10 else f"{seconds:,.1f} s"


# ---- sidebar -----------------------------------------------------------------
with st.sidebar:
    st.header("Setup")
    safe_dsn = re.sub(r"password=\S+", "password=•••", settings.pg_dsn)
    st.caption(f"**Postgres:** `{safe_dsn}` · schema `{settings.pg_schema}`")
    st.caption(f"**Warehouse:** `{settings.warehouse}`")

    try:
        pg_tables = pg.list_tables(settings)
        st.success(f"Postgres connected · {len(pg_tables)} tables")
    except Exception as e:
        pg_tables = []
        st.error(f"Postgres not reachable: {e}")

    try:
        engines = lake_engines(st.session_state.lake_generation)
        # DuckDB reads every target, so its view of the lakehouse is the reference list.
        targets = {t: engines["duckdb"].targets[t] for t in TARGET_ORDER if t in engines["duckdb"].targets}
        if targets:
            st.success(f"{len(targets)} lakehouse targets ready")
            st.caption(" · ".join(target_label(t) for t in targets))
            st.caption("**Engines:** " + " · ".join(
                f"{e.label} ({len(e.targets)} targets)" for e in engines.values()))
        else:
            st.warning("Nothing converted yet. Use the Formats tab, or `uv run pg2lake convert lineitem --formats all`.")
        if "spark" not in engines:
            st.caption("Spark is off: start it with `docker compose up -d spark`, then Reload datasets.")
        problems = {f"{name} [{e.label}]": why for e in engines.values() for name, why in e.problems.items()}
        for name, why in problems.items():
            st.warning(f"**{name}** left out: {why}")
    except Exception as e:
        engines, targets, problems = {}, {}, {}
        st.error(f"Lakehouse not available: {e}")

    st.button("Reload datasets", on_click=reload_lake, help="After converting or registering from the command line")

    st.divider()
    runs = st.slider("Timed runs per target", 1, 20, 3, help="Median, min and p95 come from these runs.")
    warmup = st.checkbox("Separate first run", value=True,
                         help="Run once before the timed runs and show it as 'first run' (cold caches).")


st.title("Postgres vs every format")
st.caption(
    "The same SQL, run by Postgres on its own tables and by DuckDB on each converted copy: "
    "Iceberg, Parquet, ORC, Avro, Vortex, Lance and Arrow IPC. Every result is checked against Postgres. "
    "Read-only: only SELECT queries are allowed."
)

query_tab, formats_tab, storage_tab = st.tabs(["Query", "Formats", "Iceberg layout"])

# ---- query tab ---------------------------------------------------------------
with query_tab:
    names = list(PRESETS) + ["Custom query"]

    def _load_preset():
        """When a preset is picked, put its SQL in the editor."""
        choice = st.session_state.preset
        if choice in PRESETS:
            st.session_state.sql = PRESETS[choice]["sql"]

    if "sql" not in st.session_state:
        st.session_state.preset = names[0]
        st.session_state.sql = PRESETS[names[0]]["sql"]

    st.selectbox("Example query", names, key="preset", on_change=_load_preset)
    if st.session_state.preset in PRESETS:
        st.caption(PRESETS[st.session_state.preset]["why"])
    st.text_area("SQL", key="sql", height=220)

    c_eng, c_tgt = st.columns([1, 3])
    chosen_engines = c_eng.multiselect("Engines", list(engines), default=list(engines),
                                       format_func=lambda e: ENGINE_LABELS[e])
    chosen_targets = c_tgt.multiselect("Formats (Postgres always runs, as the reference)",
                                       list(targets), default=list(targets), format_func=target_label)
    picked_engines = {n: engines[n] for n in chosen_engines}
    chosen = [k for k in all_keys(picked_engines) if split_key(k)[1] in chosen_targets]
    unsupported = unsupported_keys(picked_engines, chosen_targets)
    if unsupported:
        st.caption("Not supported, shown but not run: " + "; ".join(
            f"{target_label(k)} ({why})" for k, why in unsupported.items()))
    n_total = (len(chosen) + 1) * (runs + warmup)
    if st.button(f"Run on Postgres + {len(chosen)} engine × format pairs ({n_total} executions)", type="primary",
                 disabled=not engines or not pg_tables or not chosen):
        bar = st.progress(0.0, text="Starting…")

        def progress(i, n, what):
            """Move the progress bar as run_all reaches each target."""
            bar.progress(i / n, text=f"Running on {what}…" if what != "done" else "Done")

        st.session_state.multi = {
            "sql": st.session_state.sql, "runs": runs,
            "results": run_all(settings, picked_engines, st.session_state.sql, chosen, runs=runs, warmup=warmup,
                               on_progress=progress, unsupported=unsupported),
        }
        bar.empty()

    if "multi" in st.session_state:
        res = st.session_state.multi["results"]
        pg_run = res[0].result
        others = [r for r in res[1:] if r.supported]
        if pg_run.error:
            st.error(f"Postgres: {pg_run.error}")

        matched = sum(r.match is True for r in others)
        ok_runs = [r for r in res if r.supported and not r.result.error]
        if ok_runs:
            fastest = min(ok_runs, key=lambda r: r.result.median)
            c1, c2, c3 = st.columns(3)
            c1.metric("Match Postgres", f"{matched} / {len(others)}")
            c2.metric(f"Fastest (median {ms(fastest.result.median)})", fastest.label)
            if not pg_run.error and fastest.target != "postgres":
                c3.metric("vs Postgres", f"{pg_run.median / fastest.result.median:,.1f}× faster")
            elif not pg_run.error:
                runner_up = min((r for r in ok_runs if r.target != "postgres"), key=lambda r: r.result.median,
                                default=None)
                if runner_up:
                    c3.metric(f"Next best: {runner_up.label}",
                              f"{runner_up.result.median / pg_run.median:,.1f}× slower than Postgres")

        rows = []
        for r in res:
            x = r.result
            vs = None
            if not x.error and not pg_run.error and x.median:
                vs = pg_run.median / x.median
            if not r.supported:
                match = "not supported"
            else:
                match = "reference" if r.target == "postgres" else ("✓" if r.match else "✗")
            rows.append({
                "target": r.label,
                "engine": r.engine,
                "read via": read_via(r.target),
                "match": match,
                "median ms": x.median * 1000 if x.median is not None else None,
                "min ms": x.best * 1000 if x.best is not None else None,
                "p95 ms": x.p95 * 1000 if x.p95 is not None else None,
                "first run ms": x.first * 1000 if x.first is not None else None,
                "rows": len(x.rows),
                "speed vs Postgres": vs,
                "error": x.error or ("" if r.match is True or r.target == "postgres" else r.match_msg),
            })
        df = pd.DataFrame(rows)
        df = df.assign(_ns=df["match"] == "not supported").sort_values(
            ["_ns", "median ms"], na_position="last").drop(columns="_ns")
        st.dataframe(
            df, hide_index=True, width="stretch",
            column_config={
                "median ms": st.column_config.NumberColumn(format="%.1f"),
                "min ms": st.column_config.NumberColumn(format="%.1f"),
                "p95 ms": st.column_config.NumberColumn(format="%.1f"),
                "first run ms": st.column_config.NumberColumn(format="%.1f"),
                "speed vs Postgres": st.column_config.NumberColumn(format="%.2f×",
                                                                   help="Postgres median ÷ this target's median"),
            },
        )

        # Median as a bar, every timed run as a dot.
        runs_df = pd.DataFrame([
            {"target": r.label, "run": i + 1, "ms": t * 1000, "engine": r.engine}
            for r in res if r.supported and not r.result.error for i, t in enumerate(r.result.times)
        ])
        if not runs_df.empty:
            order = list(df.dropna(subset=["median ms"])["target"])
            log = st.toggle("Log scale", value=True, help="Timings can differ by 1000×")
            x = alt.X("ms:Q", title="milliseconds", scale=alt.Scale(type="log") if log else alt.Scale())
            med = runs_df.groupby(["target", "engine"], as_index=False)["ms"].median()
            # A log axis has no zero, so bars start just below the fastest run instead.
            med["base"] = runs_df["ms"].min() / 2 if log else 0
            bars = alt.Chart(med).mark_bar(opacity=0.75).encode(
                y=alt.Y("target:N", sort=order, title=None), x=x, x2="base:Q", color="engine:N",
                tooltip=["target", "engine", alt.Tooltip("ms:Q", title="median ms", format=",.1f")])
            dots = alt.Chart(runs_df).mark_circle(color="#9e9e9e", size=30, opacity=0.9).encode(
                y=alt.Y("target:N", sort=order), x=x, tooltip=["target", "run", alt.Tooltip("ms:Q", format=",.1f")])
            st.altair_chart((bars + dots).properties(height=36 * len(order) + 40), width="stretch")

        mismatches = [r for r in others if r.match is False or r.result.error]
        for r in mismatches:
            st.error(f"**{r.label}:** {r.result.error or r.match_msg}")

        show = st.selectbox("Show result from", [r.label for r in res if r.supported])
        picked = next(r for r in res if r.label == show)
        if not picked.result.error:
            st.dataframe(pd.DataFrame(picked.result.rows, columns=picked.result.columns),
                         width="stretch", height=300, hide_index=True)

        with st.expander("How fair is this comparison?"):
            st.markdown(
                "- Everything runs on this machine, from local disk. Both engines are embedded in this process "
                "(DuckDB, and ClickHouse through chDB) and use all CPU cores. Compare formats within one engine "
                "to see the format; compare engines on one format to see the engine.\n"
                "- ClickHouse reads Parquet, ORC, Avro, Arrow IPC and Iceberg natively; it has no Lance or "
                "Vortex reader, and the chDB build has no Delta reader.\n"
                "- **Spark** runs in Docker (`docker compose up -d spark`) and is reached over Spark Connect, so "
                "its times include a network round trip and Spark's per-query planning and job start-up "
                "(about 100 ms even for tiny queries). It's built for large data on many machines, not for "
                "millisecond queries on one laptop. Spark's AVG of a decimal keeps 4 more digits than the "
                "input, so computed decimals are compared at the shorter precision.\n"
                "- **ORC and Arrow IPC** have no DuckDB reader: DuckDB scans them through pyarrow, which is "
                "included in their times (ClickHouse reads them natively).\n"
                "- **Avro** is row-based: every query decodes whole rows, like Postgres without an index.\n"
                "- The first run is shown separately: it includes cold caches and, for some readers, "
                "loading metadata. Median, min and p95 come from the timed runs after it.\n"
                "- Postgres is built for single-row lookups and writes. With an index "
                "(`sql/03_postgres_indexes.sql`), it should win the point-lookup example."
            )

# ---- formats tab -------------------------------------------------------------
with formats_tab:
    with st.expander("Convert a Postgres table", expanded=not targets):
        with st.form("convert"):
            c1, c2 = st.columns(2)
            conv_tables = c1.multiselect("Tables", pg_tables, default=pg_tables[:1])
            conv_formats = c2.multiselect("Formats", list(FORMATS), default=list(FORMATS),
                                          format_func=lambda f: FORMATS[f].label)
            c3, c4 = st.columns(2)
            size = c3.text_input("Target file size", "256MB")
            sort_by = c4.text_input("Sort by (comma-separated columns, optional)", "")
            submitted = st.form_submit_button("Convert", type="primary", disabled=not pg_tables)
        if submitted:
            from pg2lake.export import export_table

            jobs = [(t, f) for t in conv_tables for f in conv_formats]
            bar = st.progress(0.0)
            for i, (t, f) in enumerate(jobs):
                bar.progress(i / len(jobs), text=f"{t} → {FORMATS[f].label}…")
                try:
                    cols = {c for c, _ in pg.columns(settings, t)}
                    sort_cols = [c.strip() for c in sort_by.split(",") if c.strip() in cols] or None
                    r = export_table(settings, t, fmt=f, target_file_size=size, sort_by=sort_cols)
                    st.write(f"✓ {t} → {FORMATS[f].label}: {r.rows:,} rows, {r.files} files, "
                             f"{human(r.bytes)} in {r.seconds:.1f}s")
                except Exception as e:
                    st.error(f"{t} → {f}: {e}")
            bar.empty()
            reload_lake()
            st.button("Show the new datasets")

    conversions = catalog.current(settings.warehouse)
    tables = sorted({c.source_table for c in conversions} | set(targets.get("iceberg", [])))
    if not tables:
        st.info("Nothing converted yet.")
    else:
        biggest = max(conversions, key=lambda c: c.rows).source_table if conversions else tables[0]
        table = st.selectbox("Table", tables, index=tables.index(biggest))
        pg_stats = pg.table_stats(settings, table) if table in pg_tables else None

        rows = []
        if pg_stats:
            rows.append({"format": "Postgres (heap + indexes)", "layout": "row-based", "read via": "Postgres",
                         "rows": pg_stats["rows_estimate"], "data files": None, "data": pg_stats["total_bytes"],
                         "avg file": None, "metadata files": None, "metadata": None, "write s": None,
                         "smaller than Postgres": 1.0, "options": ""})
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
                         "smaller than Postgres": pg_stats["total_bytes"] / c.data_bytes if pg_stats else None,
                         "options": ", ".join(opts)})
        fdf = pd.DataFrame(rows)
        shown = fdf.copy()
        for col in ["data", "avg file", "metadata"]:
            shown[col] = shown[col].map(lambda v: human(v) if pd.notna(v) else "—")
        for col in ["data files", "metadata files"]:
            shown[col] = shown[col].astype("Int64")  # blank instead of "None" for Postgres
        st.dataframe(shown, hide_index=True, width="stretch", column_config={
            "rows": st.column_config.NumberColumn(format="localized",
                                                  help="Postgres: planner estimate (reltuples)"),
            "write s": st.column_config.NumberColumn(format="%.1f"),
            "smaller than Postgres": st.column_config.NumberColumn(format="%.1f×"),
        })

        chart_df = fdf.assign(MB=fdf["data"] / (1024 * 1024), meta_KB=fdf["metadata"] / 1024)
        a, b = st.columns(2)
        with a:
            st.markdown("**Size on disk (MB)**")
            st.altair_chart(alt.Chart(chart_df).mark_bar().encode(
                y=alt.Y("format:N", sort="x", title=None), x=alt.X("MB:Q"),
                tooltip=["format", alt.Tooltip("MB:Q", format=",.1f")]).properties(height=260), width="stretch")
        with b:
            st.markdown("**Write time from Postgres (s)**")
            wt = chart_df.dropna(subset=["write s"])
            st.altair_chart(alt.Chart(wt).mark_bar().encode(
                y=alt.Y("format:N", sort="x", title=None), x=alt.X("write s:Q"),
                tooltip=["format", alt.Tooltip("write s:Q", format=",.1f")]).properties(height=260), width="stretch")
            st.caption("Avro is written by fastavro one row at a time in Python, so its time measures that writer.")

        st.markdown("#### Table formats")
        st.caption("Iceberg and Delta are metadata over the Parquet copy's files: registering copies no data. "
                   "Both take Parquet only, and reuse the Parquet copy's partitioning. A Lance dataset is "
                   "already its own table format. Re-converting the Parquet copy replaces its files, so "
                   "register again afterwards.")
        from pg2lake.tableformats import TABLE_FORMATS, register, status

        has_parquet = any(c.source_table == table and c.format == "parquet" for c in conversions)
        tf_rows, statuses = [], {}
        for tf, label in TABLE_FORMATS.items():
            stt = statuses[tf] = status(settings, table, tf)
            tf_rows.append({"table format": label, "state": stt.state,
                            "data files": stt.data_files or None,
                            "metadata files": stt.metadata_files or None,
                            "metadata": human(stt.metadata_bytes) if stt.metadata_bytes else "—",
                            "versions": stt.versions, "register s": stt.register_seconds, "detail": stt.detail})
        tdf = pd.DataFrame(tf_rows)
        for col in ["data files", "metadata files", "versions"]:
            tdf[col] = tdf[col].astype("Int64")
        tdf["register s"] = pd.to_numeric(tdf["register s"])  # None → blank
        st.dataframe(tdf, hide_index=True, width="stretch",
                     column_config={"register s": st.column_config.NumberColumn(format="%.2f")})
        cols = st.columns(len(["iceberg", "delta"]) + 1)
        for col, tf in zip(cols, ["iceberg", "delta"]):
            verb = "Register" if statuses[tf].state == "not registered" else "Re-register"
            if col.button(f"{verb} as {TABLE_FORMATS[tf]}", key=f"reg_{tf}", disabled=not has_parquet,
                          help=None if has_parquet else "Convert this table to Parquet first"):
                try:
                    with st.spinner(f"Registering {table} as {TABLE_FORMATS[tf]}…"):
                        r = register(settings, table, tf)
                    st.toast(f"✓ {table} registered as {TABLE_FORMATS[tf]} in {r.register_seconds:.2f}s")
                    reload_lake()
                    st.rerun()
                except Exception as e:
                    st.error(f"{TABLE_FORMATS[tf]}: {e}")
        if statuses["delta"].ok:
            st.caption("Note: delta-rs records no min/max stats for text columns, so Delta can't skip files "
                       "on string filters; Iceberg can.")

        st.markdown("#### Does every copy match Postgres?")
        st.caption("Row count, plus per column: sum (exact for integers and decimals), min/max, "
                   "total text length and non-null count.")
        verify_targets = all_keys(engines, table)
        if st.button(f"Verify {len(verify_targets)} engine × copy pairs of {table}",
                     disabled=not engines or not pg_stats):
            with st.spinner("Fingerprinting Postgres and every copy…"):
                st.session_state.verify = (table, verify_all(settings, engines, table, verify_targets))
        if st.session_state.get("verify", (None,))[0] == table:
            vdf = pd.DataFrame([{"copy": target_label(t), "match": "✓" if ok else "✗", "details": msg}
                                for t, ok, msg in st.session_state.verify[1]])
            st.dataframe(vdf, hide_index=True, width="stretch")

        with st.expander("Type changes on the way back"):
            st.markdown("Values are identical in every format, but some types come back different:")
            for fmt, changes in TYPE_CHANGES.items():
                st.markdown(f"- **{FORMATS[fmt].label}:** " + "; ".join(f"`{a}` → `{b}`" for a, b in changes.items()))

# ---- iceberg layout tab ------------------------------------------------------
with storage_tab:
    lake_tables = targets.get("iceberg", [])
    if not lake_tables:
        st.info("No Iceberg tables yet. Run `uv run pg2lake sync lineitem`.")
    else:
        st.caption("How each Iceberg table is split into files. Many small files slow queries down; "
                   "`pg2lake doctor` scores this.")
        t = st.selectbox("Iceberg table", lake_tables)
        l = lakehouse.table_stats(settings, t)
        sizes_mb = pd.Series(l["file_sizes"]) / (1024 * 1024)
        small = int((sizes_mb < 16).sum())
        k1, k2, k3, k4, k5 = st.columns(5)
        k1.metric("Files", f"{l['files']:,}")
        k2.metric("Smallest / largest", f"{sizes_mb.min():.1f} / {sizes_mb.max():.1f} MB")
        k3.metric("Files under 16 MB", f"{small:,}")
        k4.metric("Snapshots", l["snapshots"])
        k5.metric("Partitioning", l["partitioning"])
        bins = [0, 1, 4, 16, 64, 128, 256, float("inf")]
        labels = ["<1 MB", "1–4 MB", "4–16 MB", "16–64 MB", "64–128 MB", "128–256 MB", ">256 MB"]
        hist = pd.cut(sizes_mb, bins=bins, labels=labels, right=False).value_counts().reindex(labels)
        hist_df = pd.DataFrame({"file size": labels, "files": hist.fillna(0).astype(int).values})
        st.altair_chart(
            alt.Chart(hist_df).mark_bar()
            .encode(x=alt.X("file size:N", sort=labels, axis=alt.Axis(labelAngle=0)), y="files:Q")
            .properties(height=220),
            width="stretch",
        )
