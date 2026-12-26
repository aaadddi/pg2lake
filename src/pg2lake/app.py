"""pg2lake interface: the same SQL on Postgres and on every engine x converted copy.

Run with:  pg2lake ui

Streamlit reruns this whole script on every click, top to bottom. Expensive objects (the
engines, with their views over every copy) are built once by the cached lake_engines() and
rebuilt when an Iceberg table changes, or "Reload datasets" bumps the generation number. Results of the last run are
kept in st.session_state so they survive reruns.

It starts on the home page (app_home.py): the connections, and a button to make a new one. Opening one
puts its Settings in st.session_state.settings, and only then do the pages below exist:
  Overview        what this connection has, and where to go
  Tables          every table; one with its columns, rows, a query on the source and copies, and its copies
  Convert         convert, see per-format details, register Iceberg/Delta, verify
  Replication     tables kept up to date from Postgres's log: schedule and settings (app_cdc.py)
  History         what changed in the source, newest first, by time frame and kind (app_history.py)
  Snapshots       every capture: when, what changed, its data, and manual ones (app_snapshots.py)
  Changes         every change with its log entry (app_changes.py)
  Query           run SQL on every engine x target, compare timings and results
  Benchmark       every example query on every engine x target, saved runs
  Storage         disk use and number of files per format, next to the source
  Doctor          Iceberg table health score, the fix plan, Apply with before/after, file sizes
"""

import json
import time
from dataclasses import asdict
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

from pg2lake import app_cdc, app_changes, app_convert_form, app_history, app_home, app_missing_tables, app_roadmap, app_snapshots
from pg2lake import app_tables, app_utils
from pg2lake import benchmark, catalog, config, copy_destination, doctor, lakehouse, maintenance, presets
from pg2lake import sources, storage
from pg2lake.cli import human
from pg2lake.compare import LIVE_QUERY_KINDS
from pg2lake.config import describe, source_id
from pg2lake.formats import FORMATS, TYPE_CHANGES
from pg2lake.engines import ENGINE_LABELS, available, open_engines
from pg2lake.app_charts import main_color, series_colors
from pg2lake.app_utils import figures, table_with_more
from pg2lake.formatting import local_time, plain
from pg2lake.runner import (NOT_RUN, all_keys, missing_copies, read_via, run_all, split_key, target_label,
                            unsupported_keys, verify_all)

ASSETS = Path(__file__).parent / "assets"

st.set_page_config(page_title="Dr. Lake", page_icon="🦆", layout="wide")
# st.logo's "large" preset caps out at 32px tall; pass pixel sizes directly for a logo that
# actually reads at a glance (the wordmark is a 3.5:1 image, so 64px tall ~= 225px wide).
st.logo(str(ASSETS / "logo.svg"), size=64, icon_image=str(ASSETS / "logo_icon.svg"), icon_size=40)

# Every page's address, so that a refresh on one of them, which forgets the open connection, shows the
# home page instead of "page not found".
PAGE_PATHS = ["tables", "replication", "history", "snapshots", "changes", "convert", "query", "benchmark", "storage", "doctor", "connections"]
settings = st.session_state.get("settings")
if settings is None:
    st.navigation([st.Page(app_home.render, title="Connections", default=True),
                   *[st.Page(app_home.render, title="Connections", url_path=p) for p in PAGE_PATHS]],
                  position="hidden").run()
    st.stop()

if "lake_generation" not in st.session_state:
    st.session_state.lake_generation = 0

# Display order of targets: table formats first, then file formats in FORMATS order.
TARGET_ORDER = ["iceberg", "delta", *FORMATS]


# One entry: all ClickHouse engines share one embedded server, so views for a second database would
# replace the first one's. Switching database rebuilds the engines instead.
@st.cache_resource(max_entries=1)
def lake_engines(generation: int, warehouse: str, versions: tuple, _settings):
    """Every installed engine, each with views over every copy it can read. `versions` is only a cache key:
    views read one table version, so a commit by CDC or the doctor needs new ones."""
    return open_engines(_settings, available())


@st.cache_data(ttl=300, max_entries=8, show_spinner=False)
def example_queries(source: str, tables: tuple[str, ...], _settings) -> dict:
    """Example queries for these tables (presets.for_tables)."""
    return presets.for_tables(_settings, list(tables))


def reload_lake():
    """Bump the generation number, so lake_engines() builds fresh engines on the next rerun."""
    st.session_state.lake_generation += 1


def ms(seconds: float | None) -> str:
    """Seconds as "12.3 ms", or "1.2 s" from 10 seconds up."""
    if seconds is None:
        return "—"
    return f"{seconds * 1000:,.1f} ms" if seconds < 10 else f"{seconds:,.1f} s"


# ---- connection + lakehouse state (computed once per rerun, used by every page) ----------------
try:
    source_tables = sources.list_tables(settings)
    source_error = None
except Exception as e:
    source_tables, source_error = [], e

try:
    engines = lake_engines(st.session_state.lake_generation, str(settings.warehouse),
                           lakehouse.versions(settings), settings)
    # DuckDB reads every target, so its view of the lakehouse is the reference list.
    targets = {t: engines["duckdb"].targets[t] for t in TARGET_ORDER if t in engines["duckdb"].targets}
    problems = {}                      # {"iceberg.customer": {reason: [engines]}}: usually one reason for all
    for e in engines.values():
        for name, why in e.problems.items():
            problems.setdefault(name, {}).setdefault(why, []).append(e.label)
    lake_error = None
except Exception as e:
    engines, targets, problems, lake_error = {}, {}, {}, e

# Examples for the tables that have copies; before the first conversion, for everything in Postgres.
try:
    converted = {t for ts in targets.values() for t in ts}
    examples = example_queries(source_id(settings), tuple(t for t in source_tables if t in converted or not converted),
                               settings)
except Exception:
    examples = {}


def table_status(name: str, replicated: bool) -> str:
    """A few words for the list on the Tables page; a copy's details explain and fix it."""
    bad = [target_label(p.split(".", 1)[0]) for p, reasons in problems.items()
           if p.split(".", 1)[1] == name and "DuckDB" in {e for es in reasons.values() for e in es}]
    return ", ".join([*(["replicated"] if replicated else []), *(f"{b} needs an update" for b in bad)])


# ---- Overview page ------------------------------------------------------------------------------
def render_overview():
    """The connection at a glance: counts, and what each page does."""
    label = sources.LABELS[settings.kind]
    st.title("Overview")
    st.caption(f"{plain(app_home.name_of(settings))} · {label} · `{describe(settings)}` · {app_home.SCHEMA_LABEL[settings.kind].lower()} `{settings.schema}`")
    if source_error:
        st.error(f"{label} can't be reached: {config.redact(str(source_error), settings.dsn, settings.kind)}")
    if lake_error:
        st.error(f"The copies can't be opened: {lake_error}")

    pipeline = app_home.replicated(settings)
    figures({f"Tables in {label}": f"{len(source_tables):,}" if not source_error else "—",
             "Tables copied": f"{len({t for ts in targets.values() for t in ts}):,}",
             "Tables replicated": f"{len(pipeline):,}"})

    st.subheader("What do you want to do?")
    for row in (ACTIONS[i:i + 3] for i in range(0, len(ACTIONS), 3)):
        for col, (page, text) in zip(st.columns(3), row):
            with col.container(border=True, height="stretch"):
                st.markdown(f"**{page.title}**")
                st.caption(text)
                if st.button("Open", key=f"open_{page.title}", icon=page.icon, width="stretch"):
                    st.switch_page(page)

    with st.expander("Technical details"):
        st.markdown(f"**Copies in:** `{settings.home}`")
        if engines:
            st.markdown("**Engines:** " + ", ".join(e.label for e in engines.values()))
        if engines and "spark" not in engines:
            st.caption("Spark is off (optional): see docs/engines.md to start it, then Reload datasets.")
        for name, reasons in problems.items():
            for why, labels in reasons.items():
                st.caption(f"`{name}` isn't used by {', '.join(labels)}: {why}")
        st.button("Reload datasets", on_click=reload_lake, help="After converting or registering from the command line")


# ---- Tables page ----------------------------------------------------------------------------
def render_tables():
    """The Tables page (app_tables.py)."""
    if lake_error:
        st.title("Tables")
        st.error(f"The copies can't be opened: {lake_error}")
        return
    names = sorted({*source_tables, *(t for ts in targets.values() for t in ts), *(p.split(".", 1)[1] for p in problems)})
    replicated = app_home.replicated(settings)
    statuses = {n: (sum(n in ts for ts in targets.values()), table_status(n, n in replicated)) for n in names}
    app_tables.render(settings, names, source_tables, engines["duckdb"], statuses, reload_lake,
                      lambda: st.switch_page(convert_page))


# ---- Query page -----------------------------------------------------------------------------
def render_query():
    """Run one query on the database and on the copies, and compare times and results."""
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

    c_eng, c_tgt = st.columns([1, 3])
    chosen_engines = c_eng.multiselect("Engines", list(engines), default=list(engines),
                                       format_func=lambda e: ENGINE_LABELS[e])
    chosen_targets = c_tgt.multiselect("Formats (Postgres always runs, as the reference)",
                                       list(targets), default=list(targets), format_func=target_label)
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

        with st.expander("Result rows"):
            show = st.selectbox("Show result from", [r.label for r in res if r.ran])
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


# ---- Storage page ---------------------------------------------------------------------------
def render_storage():
    """Size and number of files of every copy, next to the database's."""
    st.title("Storage")
    per_table = storage.report(settings)
    if not per_table:
        st.info("Nothing converted yet. Pick tables and formats on the Convert page.")
        return
    names_ = list(dict.fromkeys(r["table"] for r in per_table))
    ALL = "All tables together"
    pick_t = st.selectbox("Table", [ALL, *names_] if len(names_) > 1 else names_, key="storage_table")
    missing = {}
    if pick_t == ALL:
        shown_rows, missing = storage.totals(settings)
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


def short_query(name: str) -> str:
    """\"TPC-H Q6: one year of discounted sales\" -> \"TPC-H Q6\", for chart axes."""
    return name.split(":")[0] if name.startswith(("TPC-H", "Point lookup")) else name


# ---- Benchmark page -------------------------------------------------------------------------
def render_benchmark():
    """Run the saved queries on every engine and format, and show earlier runs."""
    st.title("Benchmark")
    st.caption("Time every example query on Postgres and on every engine and format. Runs are saved.")
    with st.expander("Run a new benchmark", expanded=not benchmark.history(settings.warehouse)):
        with st.form("bench"):
            picked_q = st.multiselect("Queries", list(examples), default=list(examples), format_func=short_query)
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

            b = benchmark.run(settings, sel, {n: examples[n]["sql"] for n in picked_q}, runs=int(bench_runs),
                              label=bench_label, on_progress=bench_progress)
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


# ---- Convert page ---------------------------------------------------------------------------
def render_convert():
    """Make copies, register them as Iceberg or Delta, and verify them."""
    st.title("Convert")
    with st.expander(f"Convert a {sources.LABELS[settings.kind]} table", expanded=not targets):
        if app_convert_form.render(settings, source_tables):
            reload_lake()
            st.button("Show the new datasets")
    for folder, names in copy_destination.missing_copies(settings).items():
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
    st.caption("Iceberg and Delta use the Parquet copy's files: registering copies no data. Register again after "
               "converting to Parquet again.")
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
    table_with_more(tdf, ["table format", "state", "data files", "versions"], key="table_format_columns",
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

    st.subheader(f"Does every copy match {source_label}?")
    st.caption("Compares every row, in all columns, and each engine's totals per column. "
               "A replicated table is brought up to date first, and compared at one moment.")
    verify_targets = all_keys(engines, table)
    if st.button(f"Verify {len(verify_targets)} engine × copy pairs of {table}",
                 disabled=not engines or not source_stats):
        with st.spinner(f"Comparing {source_label} with every copy…"):
            st.session_state.verify = (table, verify_all(settings, engines, table, verify_targets))
    if st.session_state.get("verify", (None,))[0] == table:
        vdf = pd.DataFrame([{"copy": target_label(r.key), "match": r.symbol, "details": r.message}
                            for r in st.session_state.verify[1]])
        st.dataframe(vdf, hide_index=True, width="stretch")

    with st.expander("Type changes"):
        if changed.get(table):
            st.markdown(f"`{table}` is stored differently from {source_label}, because not every format has the type: "
                        + "; ".join(f"`{c}` {note}" for c, note in changed[table].items()))
        st.markdown("Values are identical in every format, but some types come back different:")
        for fmt, changes in TYPE_CHANGES.items():
            st.markdown(f"- **{FORMATS[fmt].label}:** " + "; ".join(f"`{a}` → `{b}`" for a, b in changes.items()))


# ---- Doctor page ----------------------------------------------------------------------------
def render_doctor():
    """Health score of an Iceberg table, and the fixes for it."""
    st.title("Doctor")
    lake_tables = lakehouse.list_tables(settings)
    if not lake_tables:
        st.info("No Iceberg tables yet. Run `pg2lake sync lineitem`.")
        return
    st.caption("The health of each Iceberg table, and fixes for it.")
    t = st.selectbox("Iceberg table", lake_tables)
    with st.expander("Settings"):
        d1, d2, d3 = st.columns(3)
    retention = d1.text_input("Snapshot retention", "5d", help="snapshots older than this can be expired "
                                                                "(e.g. 5d, 12h, 0)")
    small_txt = d2.text_input("Small file under", "16MB")
    sort_key = d3.text_input("Sort key (optional)", "", help="column to judge clustering on")
    retention_s, small = doctor.parse_duration(retention), doctor.parse_size(small_txt)
    tbl = lakehouse.get_catalog(settings).load_table((settings.namespace, t))
    facts = doctor.gather(tbl, name=t)
    rep = doctor.diagnose(facts, sort_key=sort_key or None, small_file_size=small, retention_s=retention_s)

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

    actions = maintenance.plan(facts, rep, retention_s=retention_s, small_file_size=small)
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
                st.session_state.applied = maintenance.apply(
                    settings, t, actions, small_file_size=small, retention_s=retention_s,
                    sort_key=sort_key or None)
            reload_lake()   # engines must see the new table version
            st.rerun()

    done = st.session_state.get("applied")
    if done and done.table == t:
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

    past = maintenance.history(settings.warehouse, t)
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


# ---- navigation inside a connection --------------------------------------------------------------
def make_page(render, title: str, icon: str, path: str, needs_postgres: bool = False):
    """A page with its planned features at the end. With `needs_postgres`, another kind of database gets a
    "coming soon" page instead."""
    def show():
        """What Streamlit runs when the page is open."""
        if needs_postgres and settings.kind not in LIVE_QUERY_KINDS:
            app_roadmap.show_coming_soon_page(title, sources.LABELS[settings.kind])
            return
        # The Replication page still opens, because it is where replication is stopped.
        if path != "connections" and app_missing_tables.explain_missing(settings) and path != "replication":
            return
        render()
        app_roadmap.show_coming_soon(path)

    return st.Page(show, title=title, icon=f":material/{icon}:", url_path=path)


def render_replication():
    """The Replication page."""
    app_cdc.render(settings, source_tables)


def render_snapshots():
    """The Snapshots page, with links to the two pages it refers to."""
    def open_changes(snapshot_id: int):
        """Open the Changes page for one snapshot."""
        app_changes.open_list(changes_snapshot=snapshot_id)
        st.switch_page(changes_page)

    app_snapshots.render(settings, lambda: st.switch_page(replication_page), open_changes)


def render_history():
    """The History page, with links to where replication is set up."""
    app_history.render(settings, lambda: st.switch_page(replication_page))


def render_changes():
    """The Changes page."""
    app_changes.render(settings)


overview_page = st.Page(render_overview, title="Overview", icon=":material/home:", default=True)
tables_page = make_page(render_tables, "Tables", "table", "tables")
replication_page = make_page(render_replication, "Replication", "sync", "replication", needs_postgres=True)
snapshots_page = make_page(render_snapshots, "Snapshots", "photo_camera", "snapshots", needs_postgres=True)
history_page = make_page(render_history, "History", "manage_history", "history", needs_postgres=True)
changes_page = make_page(render_changes, "Changes", "difference", "changes", needs_postgres=True)
convert_page = make_page(render_convert, "Convert", "swap_horiz", "convert")
storage_page = make_page(render_storage, "Storage", "database", "storage")
doctor_page = make_page(render_doctor, "Doctor", "healing", "doctor")
query_page = make_page(render_query, "Query", "search", "query", needs_postgres=True)
benchmark_page = make_page(render_benchmark, "Benchmark", "speed", "benchmark", needs_postgres=True)

# The cards on the Overview page.
ACTIONS = [
    (tables_page, "See each table's columns and rows, and query it next to its copies."),
    (replication_page, "Keep Iceberg copies up to date from the database's log, on a schedule."),
    (snapshots_page, "See every snapshot, open its data, or take one now."),
    (history_page, "Follow what changed in the database, by time frame and kind of change."),
    (changes_page, "See each change with its time, old and new values, and log entry."),
    (convert_page, "Copy tables into Parquet, Iceberg and other formats, and check the copies."),
    (storage_page, "Compare disk use and number of files."),
    (doctor_page, "Check the health of Iceberg tables, and fix them."),
    (query_page, "Run the same SQL on the database and on every copy."),
    (benchmark_page, "Time a set of queries on every engine and format."),
]

nav = st.navigation({
    "": [make_page(app_home.close, "All connections", "arrow_back", "connections")],
    app_home.name_of(settings): [overview_page, tables_page],
    "Data changes": [replication_page, history_page, snapshots_page, changes_page],
    "Copies": [convert_page, storage_page, doctor_page],
    "Compare": [query_page, benchmark_page],
})
app_utils.forget_view_of_other_page(nav.url_path)
if st.session_state.pop("just_opened", False):
    st.switch_page(overview_page)
with st.sidebar:
    if source_error:
        st.error(f"{sources.LABELS[settings.kind]} can't be reached")
nav.run()
