"""The interface's home page: the connections, and making a new one.

  render       the list with each connection's state, and "New connection" in a popup: type, then details. Above it, the
               replications that were interrupted (recovery.py), and a reminder of those that don't run (paused.py)
  open_/close  enter a connection (its Settings go in st.session_state.settings) and leave it again

Passwords stay in this browser session. The list itself is saved without them (connections.py).
"""

import time
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import replace

import streamlit as st

from ... import sources
from ...cdc import replications
from ...connection import connections
from ...connection.config import (
    NoDatabase,
    Settings,
    build_dsn,
    default_home,
    describe,
    get_settings,
    make_settings,
    redact,
    source_id,
)
from ...copies import catalog, lakehouse
from ...formatting import plain
from ...sources import logs
from ..parts import connection_test
from ..parts.utils import table_with_button
from . import paused, recovery, replication_stop

ICONS = {"postgres": "🐘", "mysql": "🐬"}
PLANNED = {"MongoDB": "🍃", "Oracle": "🏛️", "Snowflake": "❄️", "BigQuery": "🔎"}     # shown, but not built yet
URL_PLACEHOLDER = {"postgres": "postgresql://user@host:5432/dbname", "mysql": "mysql://user@host:3306/database"}
SCHEMA_LABEL = {"postgres": "Schema", "mysql": "Database"}
PROBE_SECONDS = 4            # how long the list waits for databases that don't answer
PROBE_TTL = 20               # and for how long an answer is believed


# ---------------------------------------------------------------- entering and leaving a connection

def open_(settings: Settings, name: str, stay: bool = False, end: str | None = None) -> None:
    """Enter a connection: every page now works on it. `stay`: on the page that is open, instead of Overview. `end`: on the Replication
    page, with the question whether to end this replication."""
    _forget()
    st.session_state.settings, st.session_state.connection_name = settings, name
    st.session_state.lake_generation = st.session_state.get("lake_generation", 0) + 1
    st.session_state.just_opened = not stay  # Overview, whatever address the browser is at
    if end:
        replication_stop.ask(end, replication_stop.END)
    st.rerun()


def close() -> None:
    """Back to the list. Also the page behind "All connections"."""
    _forget()
    st.rerun()


def _forget() -> None:
    """Drop everything the pages remember about the open connection: results, choices, setup steps."""
    keep = ("passwords", "lake_generation", "probes", recovery.HIDDEN)
    for k in [k for k in st.session_state if k not in keep]:
        del st.session_state[k]


def name_of(settings: Settings) -> str:
    """The name the open connection is shown under."""
    return st.session_state.get("connection_name") or connections.default_name(settings)


# ---------------------------------------------------------------- what is known about a connection

def replicated(settings: Settings) -> list[str]:
    """Tables that any replication keeps up to date; [] without creating anything on disk."""
    return replications.tables(settings)


def _copied(settings: Settings) -> int:
    """How many tables have a copy, without creating anything on disk."""
    if not (settings.warehouse / "pg2lake.db").exists():
        return 0
    return len({c.source_table for c in catalog.current(settings.warehouse)} | {t for _, t, _ in lakehouse.every_version(settings)})


def _probe(settings: Settings) -> tuple[bool, str]:
    """(reachable, "12 tables" or why not)."""
    try:
        n = len(sources.list_tables(_impatient(settings)))
        return True, f"{n} table{'s' if n != 1 else ''}"
    except Exception as e:
        return False, redact(str(e), settings.dsn, settings.kind)


def _held(settings: Settings) -> dict[str, int]:
    """{replication: how much log the database keeps for it}. Empty if it can't be asked."""
    found, _ = replications.listing(_impatient(settings))
    return {r.name: r.held_bytes for r in found if r.held_bytes}


def _impatient(settings: Settings) -> Settings:
    """The same settings, for a question that gives up before the page does."""
    if settings.kind == "postgres" and "connect_timeout" not in settings.dsn:
        return replace(settings, dsn=f"{settings.dsn} connect_timeout={PROBE_SECONDS - 1}")
    return settings


def _probe_all(items: dict[str, Settings]) -> dict[str, tuple[bool, str]]:
    """Whether each database answers."""
    return _ask_all(items, _probe, "probes", (False, "No answer"))


def _ask_all(items: dict[str, Settings], question, key: str, no_answer) -> dict:
    """{id: question(settings)}. Asks every database at once, so one that doesn't answer can't hold up the page. Answers are kept for a
    while in st.session_state[key]."""
    seen = st.session_state.setdefault(key, {})
    todo = {i: s for i, s in items.items() if i not in seen or time.time() - seen[i][0] > PROBE_TTL}
    if todo:
        pool = ThreadPoolExecutor(len(todo))
        jobs = {i: pool.submit(question, s) for i, s in todo.items()}
        wait(jobs.values(), timeout=PROBE_SECONDS)
        for i, j in jobs.items():
            seen[i] = (time.time(), j.result() if j.done() and not j.exception() else no_answer)
        pool.shutdown(wait=False)
    return {i: seen[i][1] for i in items}


def _start() -> Settings | None:
    """The database pg2lake was started with (--url, PG2LAKE_* or pg2lake.toml), or None."""
    try:
        return get_settings()
    except NoDatabase:
        return None
    except ValueError as e:
        st.error(str(e))
        return None


# ---------------------------------------------------------------- the page

def render() -> None:
    """The list, with the popup over it while a new connection is being made."""
    if st.session_state.get("home_view"):
        _new_connection()
    _list()


def _show(view: str | None) -> None:
    """Choose what the popup shows: "type", a kind of database for its details, or None to close it."""
    st.session_state.home_view = view


@st.dialog("New connection", width="large", on_dismiss=lambda: _show(None))
def _new_connection() -> None:
    """The popup: the kind of database, then its details. Buttons in it only run this function again."""
    view = st.session_state.get("home_view") or "type"
    if view == "type":
        _pick_type()
    else:
        _details(view)


def items() -> tuple[dict[str, tuple[str, Settings, bool]], dict[str, connections.Connection], str | None]:
    """({id: (name, settings, locked)} of the connections that aren't archived, every saved one, the id of the one pg2lake
    was started with). locked: its password has to be typed first. ValueError if the saved list is damaged."""
    saved = {c.id: c for c in connections.load()}
    start = _start()
    start_id = connections.connection_id(start) if start else None
    passwords = st.session_state.setdefault("passwords", {})
    found = {i: (c.name, c.settings(passwords.get(i)), c.needs_password and i not in passwords) for i, c in saved.items()}
    found = {i: v for i, v in found.items() if not saved[i].archived}
    if start and not (start_id in saved and saved[start_id].archived):
        found = {start_id: (saved[start_id].name if start_id in saved else connections.default_name(start), start, False),
                 **{i: v for i, v in found.items() if i != start_id}}
    return found, saved, start_id


def _list() -> None:
    """Every connection with its state, and the "New connection" button."""
    try:
        shown, saved, start_id = items()
    except ValueError as e:
        st.error(str(e))
        return

    head, new = st.columns([4, 1], vertical_alignment="bottom")
    head.title("Connections")
    if message := st.session_state.pop("home_message", None):
        st.success(message)
    passwords = st.session_state.passwords
    everything = shown | {i: (c.name, c.settings(passwords.get(i)), c.needs_password and i not in passwords)
                          for i, c in saved.items() if c.archived}
    recovery.render(everything, _probe)
    _remind(everything, shown)
    if not shown:
        with st.container(border=True, horizontal_alignment="center"):
            st.subheader("No connections yet")
            st.caption("Connect a database to copy its tables, compare formats and keep the copies up to date.")
            st.button("New connection", type="primary", icon=":material/add:", on_click=_show, args=("type",))
        _archive([c for c in saved.values() if c.archived])
        return
    new.button("New connection", type="primary", icon=":material/add:", width="stretch", on_click=_show, args=("type",))

    with st.spinner("Checking connections…"):
        answers = _probe_all({i: s for i, (_, s, locked) in shown.items() if not locked})
    clicked = table_with_button([_table_row(name, settings, answers.get(i)) for i, (name, settings, _) in shown.items()],
                                "Open", key="connections")
    if clicked is not None:
        i, (name, settings, locked) = list(shown.items())[clicked]
        if locked:
            ask_password(i, name, settings)
        else:
            open_(settings, name)
    for i, (name, _, _) in shown.items():
        if i in answers and not answers[i][0]:
            st.caption(f"{plain(name)} can't be reached: {answers[i][1]}")
    with st.popover("Archive or remove"):
        _manage_form({i: (name, settings) for i, (name, settings, _) in shown.items()}, start_id)
    _archive([c for c in saved.values() if c.archived])


def _remind(connections_: dict[str, tuple[str, Settings, bool]], shown: dict) -> None:
    """The replications that don't run, also of archived connections (those not in `shown`), whose databases aren't contacted."""
    rows = recovery.paused_rows(connections_)
    ask = {r.connection: r.settings for r in rows if r.connection in shown and not r.locked}

    def end(r: recovery.Row) -> None:
        """Open its Replication page with the question."""
        name = connections_[r.connection][0]
        if r.locked:
            ask_password(r.connection, name, r.settings, end=r.found.name)
        else:
            open_(r.settings, name, end=r.found.name)

    paused.render(rows, _ask_all(ask, _held, "held_logs", {}) if ask else {}, end)


def _table_row(name: str, settings: Settings, answer: tuple[bool, str] | None) -> dict:
    """One connection as a table row. `answer` is None if its password is needed."""
    status = "Password needed" if answer is None else "Connected" if answer[0] else "Not reachable"
    return {"name": f"{ICONS[settings.kind]} {name}", "type": sources.LABELS[settings.kind], "address": describe(settings),
            "schema": settings.schema, "status": status, "tables": answer[1].split()[0] if answer and answer[0] else "—",
            "copied": _copied(settings), "replicated": len(replicated(settings))}


def ask_password(i: str, name: str, settings: Settings, stay: bool = False, end: str | None = None) -> None:
    """Ask for the password of a saved connection, then open it. `stay` and `end` are those of open_()."""
    @st.dialog(f"Open {name}")
    def ask() -> None:
        """The dialog's contents."""
        with st.form(f"unlock_{i}", border=False):
            password = st.text_input("Password", type="password", key=f"password_{i}",
                                     help="Kept in this browser session only.")
            if st.form_submit_button("Open", type="primary"):
                _unlock(i, name, settings, password, stay, end)

    ask()


def _manage_form(items: dict[str, tuple[str, Settings]], start_id: str | None) -> None:
    """Archive a connection, or take it off the list for good."""
    i = st.selectbox("Connection", list(items), format_func=lambda i: items[i][0], key="manage_pick")
    name, settings = items[i]
    busy = replicated(settings)
    st.caption("**Archive** hides it from this list until you restore it. Its copies stay."
               + (" Replication goes on, if it is running." if busy else ""))
    if st.button("Archive", key=f"archive_{i}", icon=":material/archive:", width="stretch"):
        if i not in {c.id for c in connections.load()}:         # the one pg2lake was started with isn't saved yet
            connections.add(settings, name)
        connections.set_archived(i, True)
        st.session_state.home_message = f"Archived {name}"
        st.rerun()
    if i == start_id:
        st.caption("It can't be removed here, because it comes from pg2lake's own settings.")
        return
    if busy:
        st.caption(f"To remove it, first open it and use **Stop replicating**. {_why_keep(settings)}")
        return
    st.caption("**Remove** takes it off the list for good. The copies on disk stay.")
    if st.button("Remove", key=f"remove_{i}", icon=":material/delete:", width="stretch"):
        connections.remove(i)
        st.session_state.get("passwords", {}).pop(i, None)
        st.session_state.home_message = f"Removed {name} from the list"
        st.rerun()


def _why_keep(settings: Settings) -> str:
    """Why a connection with a replication stays. Nothing if a package for its kind isn't installed."""
    try:
        return logs.of(settings).TEXTS.keep
    except ImportError:
        return ""


def _archive(archived: list[connections.Connection]) -> None:
    """The archived connections, each with a button to bring it back. Their databases aren't contacted."""
    if not archived:
        return
    with st.expander(f"Archived ({len(archived)})", icon=":material/archive:"):
        clicked = table_with_button([{"name": f"{ICONS[c.kind]} {c.name}", "type": sources.LABELS[c.kind],
                                      "address": describe(c.settings()), "schema": c.schema} for c in archived],
                                    "Restore", key="archived_connections")
    if clicked is not None:
        connections.set_archived(archived[clicked].id, False)
        st.session_state.home_message = f"Restored {archived[clicked].name}"
        st.rerun()


def _unlock(i: str, name: str, settings: Settings, password: str, stay: bool = False, end: str | None = None) -> None:
    """Open a connection with the password just typed, if the database accepts it."""
    ready = make_settings(settings.dsn, password or None, settings.schema, settings.home, settings.kind)
    ok, why = _probe(ready)
    if not ok:
        st.error(why)
        return
    st.session_state.passwords[i] = password
    st.session_state.get("probes", {}).pop(i, None)
    open_(ready, name, stay, end)


def _pick_type() -> None:
    """First step of a new connection: the kind of database."""
    st.caption("What do you want to connect to?")
    choices = [(k, sources.LABELS[k], ICONS[k]) for k in sources.LABELS] + [(None, n, i) for n, i in PLANNED.items()]
    for row in (choices[n:n + 3] for n in range(0, len(choices), 3)):
        for col, (kind, label, icon) in zip(st.columns(3), row):
            with col.container(border=True):
                st.markdown(f"#### {icon} {label}")
                st.button("Choose" if kind else "Coming soon", key=f"type_{label}", disabled=kind is None,
                          width="stretch", on_click=_show, args=(kind,))


def _details(kind: str) -> None:
    """Second step: the address and password. "Test connection" shows what works and what is missing, and saves nothing. "Connect" saves
    it, if the database answers."""
    label = sources.LABELS[kind]
    st.subheader(f"{ICONS[kind]} Connect to {label}")
    with st.form("connect"):
        name = st.text_input("Name (optional)", placeholder="e.g. Shop, production")
        url = st.text_input("URL", placeholder=URL_PLACEHOLDER[kind],
                            help="Add ?sslmode=require for most hosted databases. key=value strings "
                                 "(host=... user=...) work too." if kind == "postgres" else
                                 "Add ?ssl_mode=required to insist on TLS. key=value strings (host=... user=...) "
                                 "work too.")
        password = st.text_input("Password", type="password",
                                 help="Kept in this browser session only. Leave empty if it's in the URL.")
        schema = st.text_input(SCHEMA_LABEL[kind], "public" if kind == "postgres" else "",
                               help=None if kind == "postgres" else "Leave empty if it's in the URL.")
        with st.container(horizontal=True):
            connect = st.form_submit_button("Connect", type="primary")
            test = st.form_submit_button("Test connection", icon=":material/network_check:")
    st.button("Back", icon=":material/arrow_back:", on_click=_show, args=("type",))
    if test:
        try:
            settings = _typed(kind, url, password, schema)
        except Exception as e:
            st.error(str(e).replace(password, "•••") if password else str(e))
            return
        connection_test.run(settings, password)
    if not connect:
        return
    try:
        with st.spinner(f"Connecting to {label}…"):
            settings = _connect(kind, url, password, schema)
            c = connections.add(settings, name)
    except Exception as e:
        # Errors about the URL itself never repeat it; those from the database may quote the password.
        st.error(str(e).replace(password, "•••") if password else str(e))
        return
    if c.needs_password:
        st.session_state.setdefault("passwords", {})[c.id] = _password(settings)
    st.session_state.get("probes", {}).pop(c.id, None)
    st.session_state.home_message = f"Connected to {c.name}"
    _show(None)
    st.rerun()                       # the whole page, which closes the popup


def _password(settings: Settings) -> str:
    """The password inside a DSN, to remember for this browser session."""
    from psycopg.conninfo import conninfo_to_dict

    if settings.kind == "postgres":
        return str(conninfo_to_dict(settings.dsn)["password"])
    from ...sources.mysql.source import _parse

    parts = _parse(settings.dsn)
    return parts.get("password")


def _typed(kind: str, url: str, password: str, schema: str) -> Settings:
    """Settings for what was typed, or an error saying what to change. The database isn't asked."""
    if not url.strip():
        raise ValueError(f"Enter a URL, e.g. {URL_PLACEHOLDER[kind]}")
    schema = schema.strip() or sources.get(kind).schema_in(url) or ("public" if kind == "postgres" else "")
    if not schema:
        raise ValueError(f"Enter a {SCHEMA_LABEL[kind].lower()} name.")
    dsn = build_dsn(url, password or None, kind)
    new = make_settings(dsn, None, schema, default_home(dsn, schema, kind), kind)
    start = _start()
    if start and kind == start.kind and source_id(new) == source_id(start):      # started with it: keep its folders
        new = replace(start, dsn=dsn)
    return new


def _connect(kind: str, url: str, password: str, schema: str) -> Settings:
    """Settings for a database that answers and has tables, or an error saying what to change."""
    new = _typed(kind, url, password, schema)
    try:
        tables = sources.list_tables(new)
        found = [] if tables else sources.list_schemas(new)
    except Exception as e:
        raise ConnectionError(redact(str(e), new.dsn, kind)) from None
    if not tables:
        raise ValueError(f"Connected, but {SCHEMA_LABEL[kind].lower()} {new.schema!r} has no tables. "
                         f"{SCHEMA_LABEL[kind]}s with tables: {', '.join(found) or 'none'}")
    return new
