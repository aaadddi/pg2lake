"""pg2lake interface: the same SQL on Postgres and on every engine x converted copy.

Run with:  pg2lake ui

This file only puts the interface together: the logo, the menu, and which page gets what. Every page is a file in views/.
Streamlit reruns this whole script on every click, top to bottom. What the pages share, such as the engines with their
views over every copy, comes from parts/state.py. Results are kept in st.session_state, so they survive reruns.

It starts on the home page (views/home.py): the connections, and a button to make a new one. Opening one
puts its Settings in st.session_state.settings, and only then do the pages below exist:
  Overview        what this connection has, and where to go (views/overview.py)
  Tables          every table; one with its columns, rows, a query on the source and copies, and its copies (views/tables.py)
  Convert         convert, see per-format details, register Iceberg/Delta (views/convert.py)
  Verify          whether each copy is identical to the source, and every earlier check (views/verify.py)
  Replication     tables kept up to date from the database's log: schedule and settings (views/replication.py)
  History         what changed in the source, newest first, by time frame and kind (views/history.py)
  Snapshots       every capture: when, what changed, its data, and manual ones (views/snapshots.py)
  Changes         every change with its log entry (views/changes.py)
  Query           run SQL on every engine x target, compare timings and results (views/query.py)
  Benchmark       every example query on every engine x target, saved runs (views/benchmark.py)
  Storage         disk use and number of files per format, next to the source (views/storage.py)
  Table maintenance  Iceberg table health score, the fix plan, Apply with before/after, file sizes (views/maintenance.py)
"""

from pathlib import Path

import streamlit as st

from pg2lake import sources
from pg2lake.query.compare import LIVE_QUERY_KINDS
from pg2lake.ui.parts import missing_tables, roadmap, utils
from pg2lake.ui.parts.state import load, reload_lake
from pg2lake.ui.views import (
    benchmark,
    convert,
    history,
    home,
    maintenance,
    overview,
    query,
    replication,
    replication_stop,
    snapshots,
    storage,
    verify,
)
from pg2lake.ui.views import changes as changes_view
from pg2lake.ui.views import tables as tables_view

ASSETS = Path(__file__).parent / "assets"

st.set_page_config(page_title="pg2lake", page_icon="🦆", layout="wide")
# st.logo's own sizes stop at 32px tall, so the sizes are given in pixels.
shade = "_dark" if st.context.theme.type == "dark" else ""
st.logo(str(ASSETS / f"logo{shade}.svg"), size=38, icon_image=str(ASSETS / f"logo_icon{shade}.svg"), icon_size=32)

# Every page's address, so that a refresh on one of them, which forgets the open connection, shows the
# home page instead of "page not found".
PAGE_PATHS = ["tables", "replication", "history", "snapshots", "changes", "convert", "verify", "query", "benchmark", "storage", "maintenance", "connections",
              "doctor"]                       # the old address of "maintenance"
settings = st.session_state.get("settings")
if settings is None:
    st.navigation([st.Page(home.render, title="Connections", default=True),
                   *[st.Page(home.render, title="Connections", url_path=p) for p in PAGE_PATHS]],
                  position="hidden").run()
    st.stop()

state = load(settings)


# ---- navigation inside a connection --------------------------------------------------------------
def make_page(render, title: str, icon: str, path: str, needs_postgres: bool = False):
    """A page with its planned features at the end. With `needs_postgres`, another kind of database gets a
    "coming soon" page instead."""
    def show():
        """What Streamlit runs when the page is open."""
        if needs_postgres and settings.kind not in LIVE_QUERY_KINDS:
            roadmap.show_coming_soon_page(title, sources.LABELS[settings.kind])
            return
        # The Replication page still opens, because it is where replication is stopped.
        if path != "connections" and missing_tables.explain_missing(settings) and path != "replication":
            return
        render()
        roadmap.show_coming_soon(path)

    return st.Page(show, title=title, icon=f":material/{icon}:", url_path=path)


def render_overview():
    """The Overview page, with a card for each of the others."""
    overview.render(state, ACTIONS)


def render_tables():
    """The Tables page, with a link to where copies are made."""
    if state.lake_error:
        st.title("Tables")
        st.error(f"The copies can't be opened: {state.lake_error}")
        return
    names = state.table_names()
    replicated = home.replicated(settings)
    statuses = {n: (sum(n in ts for ts in state.targets.values()), state.table_status(n, n in replicated)) for n in names}
    tables_view.render(settings, names, state.source_tables, state.engines["duckdb"], statuses, reload_lake,
                      lambda: st.switch_page(convert_page))


def render_convert():
    """The Convert page, with a link to where its copies are checked."""
    convert.render(state, lambda: st.switch_page(verify_page))


def render_replication():
    """The Replication page."""
    replication.render(settings, state.source_tables)


def render_snapshots():
    """The Snapshots page, with links to the two pages it refers to."""
    def open_changes(snapshot_id: int):
        """Open the Changes page for one snapshot."""
        changes_view.open_list(changes_snapshot=snapshot_id)
        st.switch_page(changes_page)

    snapshots.render(settings, lambda: st.switch_page(replication_page), open_changes)


def render_verify():
    """The Verify page."""
    verify.render(settings, state.engines, state.source_tables, state.problems)


def render_history():
    """The History page, with links to where replication is set up."""
    history.render(settings, lambda: st.switch_page(replication_page))


def render_changes():
    """The Changes page."""
    changes_view.render(settings)


def render_storage():
    """The Storage page."""
    storage.render(settings)


def render_maintenance():
    """The Table maintenance page."""
    maintenance.render(settings)


def render_query():
    """The Query page."""
    query.render(state)


def render_benchmark():
    """The Benchmark page."""
    benchmark.render(state)


overview_page = st.Page(render_overview, title="Overview", icon=":material/home:", default=True)
tables_page = make_page(render_tables, "Tables", "table", "tables")
replication_page = make_page(render_replication, "Replication", "sync", "replication")
snapshots_page = make_page(render_snapshots, "Snapshots", "photo_camera", "snapshots")
history_page = make_page(render_history, "History", "manage_history", "history")
changes_page = make_page(render_changes, "Changes", "difference", "changes")
convert_page = make_page(render_convert, "Convert", "swap_horiz", "convert")
verify_page = make_page(render_verify, "Verify", "fact_check", "verify")
storage_page = make_page(render_storage, "Storage", "database", "storage")
maintenance_page = make_page(render_maintenance, "Table maintenance", "healing", "maintenance")
query_page = make_page(render_query, "Query", "search", "query", needs_postgres=True)
benchmark_page = make_page(render_benchmark, "Benchmark", "speed", "benchmark", needs_postgres=True)

# The cards on the Overview page.
ACTIONS = [
    (tables_page, "See each table's columns and rows, and query it next to its copies."),
    (replication_page, "Keep Iceberg copies up to date from the database's log, on a schedule."),
    (snapshots_page, "See every snapshot, open its data, or take one now."),
    (history_page, "Follow what changed in the database, by time frame and kind of change."),
    (changes_page, "See each change with its time, old and new values, and log entry."),
    (convert_page, "Copy tables into Parquet, and make Iceberg and Delta tables of them."),
    (verify_page, "Prove that every copy is identical to the database, and see earlier checks."),
    (storage_page, "Compare disk use and number of files."),
    (maintenance_page, "Check the health of Iceberg tables, and fix them."),
    (query_page, "Run the same SQL on the database and on every copy."),
    (benchmark_page, "Time a set of queries on every engine and format."),
]

nav = st.navigation({
    "": [make_page(home.close, "All connections", "arrow_back", "connections")],
    home.name_of(settings): [overview_page, tables_page],
    "Data changes": [replication_page, history_page, snapshots_page, changes_page],
    "Copies": [convert_page, verify_page, storage_page, maintenance_page],
    "Compare": [query_page, benchmark_page],
})
utils.forget_view_of_other_page(nav.url_path)
if st.session_state.pop("just_opened", False):
    st.switch_page(replication_page if replication_stop.asked() else overview_page)
with st.sidebar:
    if state.source_error:
        st.error(f"{sources.LABELS[settings.kind]} can't be reached")
nav.run()
