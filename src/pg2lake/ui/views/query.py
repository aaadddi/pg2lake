"""The Query page: the same SQL on the database and on every copy, compared and timed."""

import altair as alt
import pandas as pd
import streamlit as st

from ...query.engines import ENGINE_LABELS
from ...query.runner import (
    NOT_RUN,
    all_keys,
    missing_copies,
    read_via,
    run_all,
    split_key,
    target_label,
    unsupported_keys,
)
from ..parts import places
from ..parts.charts import series_colors
from ..parts.s3_login import s3_trouble
from ..parts.state import State
from ..parts.utils import figures, ms, table_with_more
from .table_query import as_frame


def render(state: State) -> None:
    """Run one query on the database and on the copies, and compare times and results."""
    settings, source_tables, examples = state.settings, state.source_tables, state.examples
    engines, targets = state.engines, state.targets
    st.title("Query")
    st.caption("Run the same SELECT on Postgres and on the copies, and compare times and results.")

    names = list(examples) + ["Custom query"]

    def _load_preset():
        """When a preset is picked, put its SQL in the editor."""
        choice = st.session_state.preset
        if choice in examples:
            st.session_state.sql = examples[choice]["sql"]

    if "sql" not in st.session_state:
        st.session_state.preset = names[0]
        st.session_state.sql = examples[names[0]]["sql"] if names[0] in examples else "SELECT 1 AS one"

    st.selectbox("Example query", names, key="preset", on_change=_load_preset)
    if st.session_state.preset in examples:
        st.caption(examples[st.session_state.preset]["why"])
    st.text_area("SQL", key="sql", height=220)

    duck = engines.get("duckdb")                  # reads every format, and is the only one that reads S3
    c_eng, c_tgt = st.columns([1, 3])
    chosen_engines = c_eng.multiselect("Engines", list(engines), default=list(engines),
                                       format_func=lambda e: ENGINE_LABELS[e])
    chosen_targets = c_tgt.multiselect("Formats (Postgres always runs, as the reference)",
                                       list(targets), default=places.chosen_first(duck, list(targets)) if duck else [],
                                       format_func=lambda t: places.label(duck, t))
    c_runs, c_warm = st.columns([1, 3], vertical_alignment="bottom")
    runs = c_runs.number_input("Timed runs", 1, 20, 3, key="query_runs", help="Median, min and p95 come from these runs.")
    warmup = c_warm.checkbox("Separate first run", value=True, key="query_warmup",
                             help="Run once before the timed runs and show it as 'first run' (cold caches).")
    picked_engines = {n: engines[n] for n in chosen_engines}
    chosen = [k for k in all_keys(picked_engines) if split_key(k)[1] in chosen_targets]
    unsupported = unsupported_keys(picked_engines, chosen_targets)
    missing = missing_copies(picked_engines, st.session_state.sql, chosen)
    if not_run := {**missing, **unsupported}:
        with st.expander(f"Can't run ({len(not_run)})"):
            st.dataframe(pd.DataFrame([{"format and engine": target_label(k), "why": why} for k, why in not_run.items()]),
                         hide_index=True, width="stretch")
    n_run = len(chosen) - len(missing)
    n_total = (n_run + 1) * (runs + warmup)
    if st.button(f"Run on Postgres + {n_run} engine × format pairs ({n_total} executions)", type="primary",
                 disabled=not engines or not source_tables or not n_run):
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
        others = [r for r in res[1:] if r.ran]
        if pg_run.error:
            st.error(f"Postgres: {pg_run.error}")

        matched = sum(r.match is True for r in others)
        ok_runs = [r for r in res if r.ran and not r.result.error]
        if ok_runs:
            fastest = min(ok_runs, key=lambda r: r.result.median)
            numbers = {"Match Postgres": f"{matched} / {len(others)}",
                       f"Fastest (median {ms(fastest.result.median)})": fastest.label}
            if not pg_run.error and fastest.target != "postgres":
                numbers["vs Postgres"] = f"{pg_run.median / fastest.result.median:,.1f}× faster"
            elif not pg_run.error:
                runner_up = min((r for r in ok_runs if r.target != "postgres"), key=lambda r: r.result.median,
                                default=None)
                if runner_up:
                    numbers[f"Next best: {runner_up.label}"] = (
                        f"{runner_up.result.median / pg_run.median:,.1f}× slower than Postgres")
            figures(numbers)

        rows = []
        for r in res:
            x = r.result
            vs = None
            if not x.error and not pg_run.error and x.median:
                vs = pg_run.median / x.median
            if not r.ran:
                match = r.not_run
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
        df = df.assign(_ns=df["match"].isin(NOT_RUN)).sort_values(
            ["_ns", "median ms"], na_position="last").drop(columns="_ns")
        table_with_more(
            df, ["target", "match", "median ms", "speed vs Postgres", *(["error"] if df["error"].any() else [])],
            key="query_results", column_config={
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
            for r in res if r.ran and not r.result.error for i, t in enumerate(r.result.times)
        ])
        if not runs_df.empty:
            order = list(df.dropna(subset=["median ms"])["target"])
            log = st.toggle("Log scale", value=True, help="Timings can differ by 1000×")
            x = alt.X("ms:Q", title="milliseconds", scale=alt.Scale(type="log") if log else alt.Scale())
            med = runs_df.groupby(["target", "engine"], as_index=False)["ms"].median()
            # A log axis has no zero, so bars start just below the fastest run instead.
            med["base"] = runs_df["ms"].min() / 2 if log else 0
            bars = alt.Chart(med).mark_bar(opacity=0.75).encode(
                y=alt.Y("target:N", sort=order, title=None), x=x, x2="base:Q",
                color=alt.Color("engine:N", title=None, scale=alt.Scale(range=series_colors())),
                tooltip=["target", "engine", alt.Tooltip("ms:Q", title="median ms", format=",.1f")])
            dots = alt.Chart(runs_df).mark_circle(color="#9e9e9e", size=30, opacity=0.9).encode(
                y=alt.Y("target:N", sort=order), x=x, tooltip=["target", "run", alt.Tooltip("ms:Q", format=",.1f")])
            st.altair_chart((bars + dots).properties(height=36 * len(order) + 40), width="stretch")

        mismatches = [r for r in others if r.match is False or r.result.error]
        for r in mismatches:
            st.error(f"**{r.label}:** {r.result.error or r.match_msg}")
        s3_trouble(" ".join(r.result.error or "" for r in mismatches), "query_s3_login")

        with st.expander("Result rows"):
            show = st.selectbox("Show result from", [r.label for r in res if r.ran])
            picked = next(r for r in res if r.label == show)
            if not picked.result.error:
                st.dataframe(as_frame(picked.result.columns, picked.result.rows),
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
