"""The Benchmark page: every example query on every engine and format, and earlier runs."""

import json
import time
from dataclasses import asdict

import altair as alt
import pandas as pd
import streamlit as st

from ...formatting import local_time
from ...query import benchmark
from ...query.engines import ENGINE_LABELS
from ...query.runner import NOT_RUN, all_keys, split_key
from ..parts import places
from ..parts.state import State
from ..parts.utils import figures, table_with_more


def short_query(name: str) -> str:
    """\"TPC-H Q6: one year of discounted sales\" -> \"TPC-H Q6\", for chart axes."""
    return name.split(":")[0] if name.startswith(("TPC-H", "Point lookup")) else name


def render(state: State) -> None:
    """Run the saved queries on every engine and format, and show earlier runs."""
    settings, source_tables, engines, examples = state.settings, state.source_tables, state.engines, state.examples
    st.title("Benchmark")
    st.caption("Time every example query on Postgres and on every engine and format. Runs are saved.")
    with st.expander("Run a new benchmark", expanded=not benchmark.history(settings.warehouse)):
        with st.form("bench"):
            picked_q = st.multiselect("Queries", list(examples), default=list(examples), format_func=short_query)
            targets, duck = list(state.targets), engines.get("duckdb")
            picked_t = st.multiselect("Formats", targets, default=places.chosen_first(duck, targets) if duck else [],
                                      format_func=lambda t: places.label(duck, t))
            b1, b2, b3 = st.columns(3)
            picked_e = b1.multiselect("Engines", list(engines), default=list(engines),
                                      format_func=lambda e: ENGINE_LABELS[e])
            bench_runs = b2.number_input("Timed runs", 1, 50, 5)
            bench_label = b3.text_input("Label", placeholder="e.g. SF1, laptop")
            go = st.form_submit_button("Run benchmark", type="primary", disabled=not engines or not source_tables)
        if go and picked_q:
            sel = {n: engines[n] for n in picked_e}
            bar = st.progress(0.0, text="Starting…")

            def bench_progress(i, n, what):
                """Advance the bar as each query x target starts."""
                bar.progress(min(i / n, 1.0), text=f"{what}…" if what != "done" else "Done")

            keys = [k for k in all_keys(sel) if split_key(k)[1] in picked_t]
            b = benchmark.run(settings, sel, {n: examples[n]["sql"] for n in picked_q}, keys, runs=int(bench_runs),
                              label=bench_label, on_progress=bench_progress,
                              ask_s3=any(places.in_s3(duck, t) for t in picked_t))
            benchmark.save(settings.warehouse, b)
            st.session_state.bench_id = b.id
            bar.empty()

    saved = benchmark.history(settings.warehouse)
    if not saved:
        return
    ids = [bid for bid, _, _ in saved]

    def run_name(bid, created, label):
        """\"#3 · SF1 laptop · 2026-12-15 02:33:10 IST\" (without the label if it is only the time)."""
        unnamed = label == time.strftime("%Y-%m-%d %H:%M", time.localtime(created))
        return f"#{bid} · {local_time(created)}" if unnamed else f"#{bid} · {label} · {local_time(created)}"

    names = {bid: run_name(*row) for row in saved for bid in [row[0]]}
    default = ids.index(st.session_state.get("bench_id", ids[0])) if st.session_state.get(
        "bench_id", ids[0]) in ids else 0
    bid = st.selectbox("Saved run", ids, index=default, format_func=names.get)
    b = benchmark.load(settings.warehouse, bid)
    qd = pd.DataFrame(b.queries)
    ran = qd[(qd["key"] != "postgres") & ~qd["match"].isin(NOT_RUN)]

    figures({"Queries": f"{len(b.sql):,}", "Engine × format": f"{ran['key'].nunique():,}",
             "Match Postgres": f"{(ran['match'] == 'yes').sum()} / {len(ran)}", "Took": f"{b.seconds:,.0f} s"},
            {"Took": f"{b.runs} timed runs per pair{', after a first run' if b.warmup else ''}"})
    for q in b.mismatches:
        st.error(f"**{short_query(q['query'])} · {q['target']}:** {q['error']}")

    # Heatmap: rows = format · engine, columns = queries; colour = speed vs Postgres (log scale).
    heat = qd[~qd["match"].isin(NOT_RUN)].assign(
        q=lambda d: d["query"].map(short_query),
        ms=lambda d: d["median_ms"],
        speed=lambda d: d["vs_postgres"].clip(lower=1e-3))
    order = (heat.groupby("target")["speed"].apply(lambda v: float(pd.Series(v).prod() ** (1 / len(v))))
             .sort_values(ascending=False).index.tolist())
    base = alt.Chart(heat).encode(
        x=alt.X("q:N", title=None, sort=[short_query(n) for n in b.sql], axis=alt.Axis(labelAngle=-20)),
        y=alt.Y("target:N", title=None, sort=order))
    rect = base.mark_rect().encode(
        color=alt.Color("speed:Q", title="× vs Postgres",
                        scale=alt.Scale(type="log", scheme="redblue", domainMid=1)),
        tooltip=["query", "target", "engine", alt.Tooltip("ms:Q", title="median ms", format=",.2f"),
                 alt.Tooltip("speed:Q", title="× vs Postgres", format=",.2f"), "match"])
    text = base.mark_text(fontSize=11).encode(
        text=alt.Text("ms:Q", format=",.1f"),
        color=alt.condition("datum.speed > 20 || datum.speed < 0.05", alt.value("white"), alt.value("black")))
    st.subheader("Median ms per query")
    st.caption("Blue is faster than Postgres, red is slower. Rows are ordered by their average speed-up.")
    st.altair_chart((rect + text).properties(height=26 * len(order) + 60), width="stretch")

    best = []
    for name in b.sql:
        rows_q = qd[(qd["query"] == name) & qd["match"].isin(["yes", "reference"])].dropna(subset=["median_ms"])
        if rows_q.empty:
            continue
        top = rows_q.sort_values("median_ms").iloc[0]
        pg_ms = rows_q.loc[rows_q["key"] == "postgres", "median_ms"]
        best.append({"query": short_query(name), "fastest": top["target"], "engine": top["engine"],
                     "median ms": top["median_ms"],
                     "Postgres ms": pg_ms.iloc[0] if len(pg_ms) else None,
                     "× vs Postgres": (pg_ms.iloc[0] / top["median_ms"]) if len(pg_ms) else None})
    st.subheader("Fastest per query")
    main = ["query", "fastest", "median ms", "× vs Postgres"]
    table_with_more(pd.DataFrame(best, columns=[*main[:2], "engine", "median ms", "Postgres ms", main[3]]), main,
                    key="fastest_columns", column_config={
        "median ms": st.column_config.NumberColumn(format="%.2f"),
        "Postgres ms": st.column_config.NumberColumn(format="%.2f"),
        "× vs Postgres": st.column_config.NumberColumn(format="%.1f×")})

    with st.expander("One query on every engine and format"):
        one = st.selectbox("Format × engine table for", list(b.sql), format_func=short_query)
        header, mrows = benchmark.query_matrix(b, one)
        st.dataframe(pd.DataFrame([[c.replace("**", "") for c in r] for r in mrows], columns=header),
                     hide_index=True, width="stretch")
        not_run = [q for q in b.queries if q["query"] == one and q["match"] in NOT_RUN]
        if not_run:
            st.dataframe(pd.DataFrame([{"format and engine": q["target"], "why": q["error"]} for q in not_run]),
                         hide_index=True, width="stretch")
    with st.popover("Download", icon=":material/download:"):
        stem = f"pg2lake-bench-{b.id}"
        st.download_button("report.md", benchmark.markdown(b), f"{stem}.md", "text/markdown")
        st.download_button("queries.csv", benchmark.queries_csv(b), f"{stem}-queries.csv", "text/csv")
        st.download_button("storage.csv", benchmark.storage_csv(b), f"{stem}-storage.csv", "text/csv")
        st.download_button("benchmark.json", json.dumps(asdict(b), indent=2, default=str), f"{stem}.json",
                           "application/json")
