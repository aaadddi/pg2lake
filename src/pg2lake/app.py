"""pg2lake comparison interface: the same SQL on Postgres and on the lakehouse.

Run with:  uv run pg2lake ui
"""

import re

import altair as alt
import pandas as pd
import streamlit as st

from pg2lake import lakehouse, pg
from pg2lake.cli import human
from pg2lake.compare import compare, run_lakehouse, run_postgres
from pg2lake.config import get_settings
from pg2lake.presets import PRESETS

st.set_page_config(page_title="pg2lake: Postgres vs Lakehouse", page_icon="🦆", layout="wide")
settings = get_settings()

if "lake_generation" not in st.session_state:
    st.session_state.lake_generation = 0


@st.cache_resource
def lake_connection(generation: int):
    return lakehouse.connect(settings)


def ms(seconds: float | None) -> str:
    if seconds is None:
        return "—"
    return f"{seconds * 1000:,.1f} ms" if seconds < 10 else f"{seconds:,.1f} s"


# ---- sidebar -----------------------------------------------------------------
with st.sidebar:
    st.header("Setup")
    safe_dsn = re.sub(r"password=\S+", "password=•••", settings.pg_dsn)
    st.caption(f"**Postgres:** `{safe_dsn}` · schema `{settings.pg_schema}`")
    st.caption(f"**Lakehouse:** `{settings.warehouse}` · namespace `{settings.namespace}`")

    try:
        pg_tables = pg.list_tables(settings)
        st.success(f"Postgres connected · {len(pg_tables)} tables")
    except Exception as e:
        pg_tables = []
        st.error(f"Postgres not reachable: {e}")

    try:
        con, reader = lake_connection(st.session_state.lake_generation)
        lake_tables = lakehouse.list_tables(settings)
        if lake_tables:
            st.success(f"Lakehouse ready · {len(lake_tables)} tables")
        else:
            st.warning("Lakehouse is empty. Run `uv run pg2lake sync lineitem orders customer`.")
        st.caption(f"Reader: `{reader}`")
    except Exception as e:
        con, lake_tables = None, []
        st.error(f"Lakehouse not available: {e}")

    if st.button("Reload lakehouse tables", help="After running pg2lake sync / register"):
        st.session_state.lake_generation += 1
        st.rerun()

    runs = st.slider("Runs per engine", 1, 10, 3, help="The median is used. Run 1 is often slower (cold cache).")


st.title("Postgres vs Lakehouse")
st.caption(
    "The same SQL, run by Postgres on its own tables and by DuckDB on the Iceberg copy "
    "in Parquet files. Read-only: only SELECT queries are allowed."
)

query_tab, storage_tab = st.tabs(["Query", "Storage"])

# ---- query tab ---------------------------------------------------------------
with query_tab:
    names = list(PRESETS) + ["Custom query"]

    def _load_preset():
        choice = st.session_state.preset
        if choice in PRESETS:
            st.session_state.sql = PRESETS[choice]["sql"]

    if "sql" not in st.session_state:
        st.session_state.preset = names[0]
        st.session_state.sql = PRESETS[names[0]]["sql"]

    st.selectbox("Example query", names, key="preset", on_change=_load_preset)
    if st.session_state.preset in PRESETS:
        st.caption(PRESETS[st.session_state.preset]["why"])
    st.text_area("SQL", key="sql", height=240)

    if st.button("Run on both", type="primary", disabled=con is None or not pg_tables):
        with st.spinner("Running on Postgres…"):
            a = run_postgres(settings, st.session_state.sql, runs=runs)
        with st.spinner("Running on the lakehouse…"):
            b = run_lakehouse(con, st.session_state.sql, runs=runs)
        st.session_state.result = (a, b)

    if "result" in st.session_state:
        a, b = st.session_state.result

        if not a.error and not b.error:
            fast, slow = (a, b) if a.median <= b.median else (b, a)
            factor = slow.median / fast.median if fast.median else float("inf")
            st.subheader(f"{fast.engine.split(' (')[0]} was {factor:,.1f}× faster")
            ok, msg = compare(a, b)
            (st.success if ok else st.error)(("✓ " if ok else "✗ ") + msg)

        left, right = st.columns(2)
        for col, r in ((left, a), (right, b)):
            with col:
                st.markdown(f"#### {r.engine}")
                if r.error:
                    st.error(r.error)
                    continue
                m1, m2, m3 = st.columns(3)
                m1.metric("Median", ms(r.median))
                m2.metric("First run", ms(r.first))
                m3.metric("Rows", f"{len(r.rows):,}{'+' if r.truncated else ''}")
                st.dataframe(pd.DataFrame(r.rows, columns=r.columns), width="stretch", height=300, hide_index=True)

        if not a.error and not b.error:
            times = pd.DataFrame(
                {"Postgres": [t * 1000 for t in a.times], "Lakehouse": [t * 1000 for t in b.times]},
                index=[f"run {i + 1}" for i in range(len(a.times))],
            )
            st.markdown("**Time per run (ms)**")
            st.bar_chart(times, stack=False, height=220)

        with st.expander("How fair is this comparison?"):
            st.markdown(
                "- Both engines run on this machine. Postgres uses its default settings; "
                "DuckDB uses all CPU cores by default.\n"
                "- Run 1 can be slower on both sides while data is read into memory; the median hides that.\n"
                "- Postgres is built for single-row lookups and writes. With an index "
                "(`sql/03_postgres_indexes.sql`), it should win the point-lookup example.\n"
                "- The lakehouse wins on scans and aggregations because Parquet is columnar and compressed, "
                "and Iceberg metadata lets DuckDB skip files that can't match."
            )

# ---- storage tab -------------------------------------------------------------
with storage_tab:
    if not pg_tables:
        st.info("Connect Postgres to see storage numbers.")
    else:
        rows = []
        for t in pg_tables:
            p = pg.table_stats(settings, t)
            row = {
                "table": t,
                "Postgres total": p["total_bytes"],
                "Postgres indexes": p["index_bytes"],
                "Lakehouse": None,
                "files": None,
                "avg file": None,
                "smaller by": None,
                "partitioning": "not in lakehouse",
            }
            if t in lake_tables:
                l = lakehouse.table_stats(settings, t)
                row.update({
                    "Lakehouse": l["bytes"],
                    "files": l["files"],
                    "avg file": l["bytes"] / l["files"] if l["files"] else 0,
                    "smaller by": p["total_bytes"] / l["bytes"] if l["bytes"] else None,
                    "partitioning": l["partitioning"],
                })
            rows.append(row)
        df = pd.DataFrame(rows)

        total_pg = df["Postgres total"].sum()
        total_lake = df["Lakehouse"].dropna().sum()
        in_lake = df[df["Lakehouse"].notna()]
        c1, c2, c3 = st.columns(3)
        c1.metric("Postgres (all tables)", human(total_pg))
        c2.metric("Lakehouse (synced tables)", human(total_lake))
        if len(in_lake):
            c3.metric("Synced tables are", f"{in_lake['Postgres total'].sum() / in_lake['Lakehouse'].sum():.1f}× smaller")

        shown = df.copy()
        for c in ["Postgres total", "Postgres indexes", "Lakehouse", "avg file"]:
            shown[c] = shown[c].map(lambda v: human(v) if pd.notna(v) else "—")
        shown["smaller by"] = shown["smaller by"].map(lambda v: f"{v:.1f}×" if pd.notna(v) else "—")
        shown["files"] = shown["files"].map(lambda v: f"{int(v):,}" if pd.notna(v) else "—")
        st.dataframe(shown, width="stretch", hide_index=True)

        if len(in_lake):
            st.markdown("**Size on disk (MB)**")
            chart = in_lake.set_index("table")[["Postgres total", "Lakehouse"]] / (1024 * 1024)
            st.bar_chart(chart, stack=False, height=260)

            st.markdown("#### File layout")
            st.caption("How each lakehouse table is split into files. Many small files slow queries down; the doctor will analyze this.")
            t = st.selectbox("Table", list(in_lake["table"]))
            l = lakehouse.table_stats(settings, t)
            sizes_mb = pd.Series(l["file_sizes"]) / (1024 * 1024)
            small = int((sizes_mb < 16).sum())
            k1, k2, k3, k4 = st.columns(4)
            k1.metric("Files", f"{l['files']:,}")
            k2.metric("Smallest / largest", f"{sizes_mb.min():.1f} / {sizes_mb.max():.1f} MB")
            k3.metric("Files under 16 MB", f"{small:,}")
            k4.metric("Snapshots", l["snapshots"])
            bins = [0, 1, 4, 16, 64, 128, 256, float("inf")]
            labels = ["<1 MB", "1–4 MB", "4–16 MB", "16–64 MB", "64–128 MB", "128–256 MB", ">256 MB"]
            hist = pd.cut(sizes_mb, bins=bins, labels=labels, right=False).value_counts().reindex(labels)
            hist_df = pd.DataFrame({"file size": labels, "files": hist.fillna(0).astype(int).values})
            st.altair_chart(
                alt.Chart(hist_df)
                .mark_bar()
                .encode(x=alt.X("file size:N", sort=labels, axis=alt.Axis(labelAngle=0)), y="files:Q")
                .properties(height=220),
                width="stretch",
            )
