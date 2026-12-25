"""The interface's home page: the connections, and making a new one.

  render       the list with each connection's state, or the "New connection" steps: type, then details
  open_/close  enter a connection (its Settings go in st.session_state.settings) and leave it again

Passwords stay in this browser session. The list itself is saved without them (connections.py).
"""

import time
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import replace

import streamlit as st

from . import catalog, connections, lakehouse, sources
from .app_utils import table_with_button
from .cdc import state
from .config import DEFAULT_DSN, Settings, build_dsn, default_home, describe, get_settings, make_settings, redact, source_id
from .formatting import plain

ICONS = {"postgres": "🐘", "mysql": "🐬"}
PLANNED = {"MongoDB": "🍃", "Oracle": "🏛️", "Snowflake": "❄️", "BigQuery": "🔎"}     # shown, but not built yet
URL_PLACEHOLDER = {"postgres": "postgresql://user@host:5432/dbname", "mysql": "mysql://user@host:3306/database"}
SCHEMA_LABEL = {"postgres": "Schema", "mysql": "Database"}
PROBE_SECONDS = 4            # how long the list waits for databases that don't answer
PROBE_TTL = 20               # and for how long an answer is believed


# ---------------------------------------------------------------- entering and leaving a connection

def open_(settings: Settings, name: str) -> None:
    """Enter a connection: every page now works on it."""
    _forget()
    st.session_state.settings, st.session_state.connection_name = settings, name
    st.session_state.lake_generation = st.session_state.get("lake_generation", 0) + 1
    st.session_state.just_opened = True      # start on Overview, whatever address the browser is at
    st.rerun()


def close() -> None:
    """Back to the list. Also the page behind "All connections"."""
    _forget()
    st.rerun()


def _forget() -> None:
    """Drop everything the pages remember about the open connection: results, choices, setup steps."""
    keep = ("passwords", "lake_generation", "probes")
    for k in [k for k in st.session_state if k not in keep]:
        del st.session_state[k]


def name_of(settings: Settings) -> str:
    """The name the open connection is shown under."""
    return st.session_state.get("connection_name") or connections.default_name(settings)


# ---------------------------------------------------------------- what is known about a connection

def replicated(settings: Settings) -> list[str]:
    """Tables CDC keeps up to date; [] without creating anything on disk."""
    if not (settings.warehouse / "pg2lake.db").exists():
        return []
    p = state.load(settings.warehouse)
    return p.tables if p else []


def _copied(settings: Settings) -> int:
    """How many tables have a copy, without creating anything on disk."""
    if not (settings.warehouse / "pg2lake.db").exists():
        return 0
    return len({c.source_table for c in catalog.current(settings.warehouse)} | {t for t, _ in lakehouse.versions(settings)})


def _probe(settings: Settings) -> tuple[bool, str]:
    """(reachable, "12 tables" or why not)."""
    try:
        if settings.kind == "postgres" and "connect_timeout" not in settings.dsn:
            settings = replace(settings, dsn=f"{settings.dsn} connect_timeout={PROBE_SECONDS - 1}")
        n = len(sources.list_tables(settings))
        return True, f"{n} table{'s' if n != 1 else ''}"
    except Exception as e:
        return False, redact(str(e), settings.dsn, settings.kind)


def _probe_all(items: dict[str, Settings]) -> dict[str, tuple[bool, str]]:
    """Ask every database at once, so one that doesn't answer can't hold up the page."""
    seen = st.session_state.setdefault("probes", {})
    todo = {i: s for i, s in items.items() if i not in seen or time.time() - seen[i][0] > PROBE_TTL}
    if todo:
        pool = ThreadPoolExecutor(len(todo))
        jobs = {i: pool.submit(_probe, s) for i, s in todo.items()}
        wait(jobs.values(), timeout=PROBE_SECONDS)
        for i, j in jobs.items():
            seen[i] = (time.time(), j.result() if j.done() else (False, "No answer"))
        pool.shutdown(wait=False)
    return {i: seen[i][1] for i in items}


def _start() -> Settings | None:
    """The database pg2lake was started with (--url or PG2LAKE_*). The built-in default, the README's local
    Postgres, only counts if it is there or has copies: most people never asked for it."""
    try:
        s = get_settings()
    except ValueError:
        return None
    if s.dsn != build_dsn(DEFAULT_DSN) or (s.warehouse / "pg2lake.db").exists():
        return s
    return s if _probe_all({connections.connection_id(s): s})[connections.connection_id(s)][0] else None


# ---------------------------------------------------------------- the page

def render() -> None:
    """The list, or the step of "New connection" that is open."""
    view = st.session_state.get("home_view")
    if view == "type":
        _pick_type()
    elif view:
        _details(view)
    else:
        _list()


def _show(view: str | None) -> None:
    """Go to a step: "type", a kind of database for its details, or None for the list."""
    st.session_state.home_view = view
    st.rerun()


def _list() -> None:
    """Every connection with its state, and the "New connection" button."""
    try:
        saved = {c.id: c for c in connections.load()}
    except ValueError as e:
        st.error(str(e))
        return
    start = _start()
    start_id = connections.connection_id(start) if start else None
    passwords = st.session_state.setdefault("passwords", {})

    # id -> (name, settings, locked: its password has to be typed first)
    items = {i: (c.name, c.settings(passwords.get(i)), c.needs_password and i not in passwords) for i, c in saved.items()}
    if start:
        items = {start_id: (saved[start_id].name if start_id in saved else connections.default_name(start), start, False),
                 **{i: v for i, v in items.items() if i != start_id}}

    head, new = st.columns([4, 1], vertical_alignment="bottom")
    head.title("Connections")
    if message := st.session_state.pop("home_message", None):
        st.success(message)
    if not items:
        with st.container(border=True, horizontal_alignment="center"):
            st.subheader("No connections yet")
            st.caption("Connect a database to copy its tables, compare formats and keep the copies up to date.")
            if st.button("New connection", type="primary", icon=":material/add:"):
                _show("type")
        return
    if new.button("New connection", type="primary", icon=":material/add:", width="stretch"):
        _show("type")

    with st.spinner("Checking connections…"):
        answers = _probe_all({i: s for i, (_, s, locked) in items.items() if not locked})
    clicked = table_with_button([_table_row(name, settings, answers.get(i)) for i, (name, settings, _) in items.items()],
                                "Open", key="connections")
    if clicked is not None:
        i, (name, settings, locked) = list(items.items())[clicked]
        if locked:
            _ask_password(i, name, settings)
        else:
            open_(settings, name)
    for i, (name, _, _) in items.items():
        if i in answers and not answers[i][0]:
            st.caption(f"{plain(name)} can't be reached: {answers[i][1]}")
    removable = {i: (name, settings) for i, (name, settings, _) in items.items() if i in saved and i != start_id}
    if removable:
        with st.popover("Remove a connection"):
            _remove_form(removable)


def _table_row(name: str, settings: Settings, answer: tuple[bool, str] | None) -> dict:
    """One connection as a table row. `answer` is None if its password is needed."""
    status = "Password needed" if answer is None else "Connected" if answer[0] else "Not reachable"
    return {"name": f"{ICONS[settings.kind]} {name}", "type": sources.LABELS[settings.kind], "address": describe(settings),
            "schema": settings.schema, "status": status, "tables": answer[1].split()[0] if answer and answer[0] else "—",
            "copied": _copied(settings), "replicated": len(replicated(settings))}


def _ask_password(i: str, name: str, settings: Settings) -> None:
    """Ask for the password of a saved connection, then open it."""
    @st.dialog(f"Open {name}")
    def ask() -> None:
        """The dialog's contents."""
        with st.form(f"unlock_{i}", border=False):
            password = st.text_input("Password", type="password", key=f"password_{i}",
                                     help="Kept in this browser session only.")
            if st.form_submit_button("Open", type="primary"):
                _unlock(i, name, settings, password)

    ask()


def _remove_form(removable: dict[str, tuple[str, Settings]]) -> None:
    """Take a connection off the list."""
    i = st.selectbox("Connection", list(removable), format_func=lambda i: removable[i][0], key="remove_pick")
    name, settings = removable[i]
    if replicated(settings):
        st.write("Its tables are being replicated. Open it and use **Stop replicating** first, or Postgres keeps its log "
                 "for them.")
        return
    st.write("Remove it from this list? The copies on disk stay.")
    if st.button("Remove", key=f"remove_{i}"):
        connections.remove(i)
        st.session_state.get("passwords", {}).pop(i, None)
        st.session_state.home_message = f"Removed {name} from the list"
        st.rerun()


def _unlock(i: str, name: str, settings: Settings, password: str) -> None:
    """Open a connection with the password just typed, if the database accepts it."""
    ready = make_settings(settings.dsn, password or None, settings.schema, settings.home, settings.kind)
    ok, why = _probe(ready)
    if not ok:
        st.error(why)
        return
    st.session_state.passwords[i] = password
    st.session_state.get("probes", {}).pop(i, None)
    open_(ready, name)


def _pick_type() -> None:
    """First step of a new connection: the kind of database."""
    st.title("New connection")
    st.caption("What do you want to connect to?")
    choices = [(k, sources.LABELS[k], ICONS[k]) for k in sources.LABELS] + [(None, n, i) for n, i in PLANNED.items()]
    for row in (choices[n:n + 3] for n in range(0, len(choices), 3)):
        for col, (kind, label, icon) in zip(st.columns(3), row):
            with col.container(border=True):
                st.markdown(f"#### {icon} {label}")
                if st.button("Choose" if kind else "Coming soon", key=f"type_{label}", disabled=kind is None,
                             width="stretch"):
                    _show(kind)
    if st.button("Cancel", icon=":material/arrow_back:"):
        _show(None)


def _details(kind: str) -> None:
    """Second step: the address and password. Saved only if the database answers."""
    label = sources.LABELS[kind]
    st.title(f"Connect to {label}")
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
        connect = st.form_submit_button("Connect", type="primary")
    if st.button("Back", icon=":material/arrow_back:"):
        _show("type")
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


def _password(settings: Settings) -> str:
    """The password inside a DSN, to remember for this browser session."""
    from psycopg.conninfo import conninfo_to_dict

    if settings.kind == "postgres":
        return str(conninfo_to_dict(settings.dsn)["password"])
    from .sources.mysql import _parse

    parts = _parse(settings.dsn)
    return parts.get("password")


def _connect(kind: str, url: str, password: str, schema: str) -> Settings:
    """Settings for a database that answers and has tables, or an error saying what to change."""
    if not url.strip():
        raise ValueError(f"Enter a URL, e.g. {URL_PLACEHOLDER[kind]}")
    schema = schema.strip() or sources.get(kind).schema_in(url) or ("public" if kind == "postgres" else "")
    if not schema:
        raise ValueError(f"Enter a {SCHEMA_LABEL[kind].lower()} name.")
    dsn = build_dsn(url, password or None, kind)
    new = make_settings(dsn, None, schema, default_home(dsn, schema, kind), kind)
    start = get_settings()
    if kind == start.kind and source_id(new) == source_id(start):      # started with it: keep its folders
        new = replace(start, dsn=dsn)
    try:
        tables = sources.list_tables(new)
        found = [] if tables else sources.list_schemas(new)
    except Exception as e:
        raise ConnectionError(redact(str(e), dsn, kind)) from None
    if not tables:
        raise ValueError(f"Connected, but {SCHEMA_LABEL[kind].lower()} {schema!r} has no tables. "
                         f"{SCHEMA_LABEL[kind]}s with tables: {', '.join(found) or 'none'}")
    return new
