"""The steps that set up replication: tables -> format -> destination -> schedule -> first snapshot.

They are the same for every kind of source. Where the sources differ, their log modules say what to ask and to tell (sources/logs.py).
Nothing is created in the source before the last button.
"""

import pandas as pd
import streamlit as st

from ...cdc import CDC, background, replications
from ...cdc.destination import check_unused, prepare, resolve_folder
from ...cdc.main import DESTINATIONS
from ...connection import workspaces
from ...connection.config import Settings, redact
from ...copies.formats import FORMATS
from ...doctor.health import parse_duration, parse_size
from ...formatting import counted
from ...sources import LABELS, logs
from ...sources.changes import TABLES, Check
from ...storage import s3
from ..parts.folder_picker import folder_input
from ..parts.s3_login import s3_login, version
from ..parts.utils import show_error

STEPS = ["Tables", "Format", "Destination", "Schedule", "First snapshot"]
PLACES = {"local": "This computer", "s3": "Amazon S3"}
INTERVALS = {"5s": "Every 5 seconds", "30s": "Every 30 seconds", "60s": "Every minute", "5m": "Every 5 minutes",
             "15m": "Every 15 minutes", "1h": "Every hour", "6h": "Every 6 hours", "1d": "Every day"}
DEFAULTS = {"name": workspaces.MAIN, "tables": [], "format": "iceberg", "destination": "local", "folder": "", "s3_folder": "",
            "every": "60s", "retention": "1h", "size": "64MB", "log_limit": "2GB", "copy_again": "1h", "start": True}
COPY_AGAIN = {"10m": "10 minutes", "1h": "1 hour", "6h": "6 hours", "1d": "1 day"}

LOG_LIMIT = "Disk for saved changes"
LOG_LIMIT_HELP = ("The most that changes may take on this computer until they are applied, such as while S3 is away. Nothing that isn't "
                  "applied is deleted: when the space is used up, saving waits, and the page warns before.")
COPY_AGAIN_EVERY = "Copy a table again at most every"
WATCH_SESSIONS, WATCH_SESSIONS_EVERY = ["1s", "5s", "30s", "1m", "5m"], "Look for sessions without logging every"
WATCH_SESSIONS_HELP = ("An administrator can turn MySQL's logging off for a session, and its changes then don't reach the copy. While such a "
                       "session is open, pg2lake sees it. Each look is one small query.")
AFTER_A_RESTART = "After a restart of this computer, open pg2lake to go on: it lists what was interrupted."


def what_it_does(settings: Settings) -> str:
    """Replication in one sentence."""
    return f"Copy tables once, then apply every later insert, update and delete from {LABELS[settings.kind]}'s log."


def start_button(tables: list[str], label: str, name: str = "") -> None:
    """The button that opens the setup, for a new replication or to repeat the one called `name`."""
    if not tables:
        st.info("Setting up replication needs the database, which has no tables or can't be reached right now.")
    elif st.button(label, type="primary"):
        _forget()
        if name:
            st.session_state.cdc_plan = {"name": name, "again": True}
        _go(0)


def _forget() -> None:
    """Drop the choices of an earlier setup, with their widgets."""
    for key in ("cdc_step", "cdc_plan", "cdc_checks", "cdc_s3_checked", *(f"cdc_{choice}" for choice in DEFAULTS)):
        st.session_state.pop(key, None)


def _free_name(settings: Settings) -> str:
    """A name to suggest: "main" for the first, then "replication-2" and so on."""
    taken = workspaces.every(settings)
    if not replications.active(settings):
        return workspaces.MAIN
    return next(name for n in range(2, len(taken) + 3) if (name := f"replication-{n}") not in taken)


def render(settings: Settings, tables: list[str], opened) -> None:
    """The current step, with buttons to move between them. `opened(name)` is called when the replication is set up."""
    st.caption(what_it_does(settings))
    # Widgets of earlier steps aren't drawn, and Streamlit forgets those, so choices are kept here.
    # A setup that was open while pg2lake was updated may lack newer choices: those get their default.
    given = st.session_state.get("cdc_plan", {})
    plan = st.session_state.cdc_plan = {**DEFAULTS, "name": given.get("name") or _free_name(settings), **given}
    step = st.session_state.cdc_step

    st.markdown(" → ".join(f"**{i + 1}\\. {s}**" if i == step else f"{i + 1}\\. {s}" for i, s in enumerate(STEPS)))
    with st.container(border=True):
        ready = _name(settings, plan) if step == 0 else True
        settings = workspaces.workspace(settings, plan["name"])
        ready = [_tables, _format, _destination, _schedule, _snapshot][step](settings, tables, plan) and ready
        back, forward, _ = st.columns([2, 4, 5])
        if back.button("Back" if step else "Cancel", key="cdc_back"):
            _go(step - 1 if step else None)
        if step < len(STEPS) - 1:
            if forward.button("Next", type="primary", disabled=not ready, key="cdc_next"):
                _go(step + 1)
        elif forward.button("Take the first snapshot", type="primary", disabled=not ready, key="cdc_first_snapshot"):
            try:
                with st.spinner(logs.of(settings).TEXTS.copying):
                    CDC(settings).init(plan["tables"], format=plan["format"], destination=plan["destination"],
                                       folder=_folder_text(plan),
                                       every_s=parse_duration(plan["every"]), retention_s=parse_duration(plan["retention"]),
                                       target_file_size=plan["size"], replace=plan.get("replace", False), **_log_options(settings, plan))
            except Exception as e:
                show_error(e, settings)
                return
            if plan["start"]:
                try:
                    with st.spinner("Starting the schedule…"):
                        background.start(settings)
                except Exception as e:                # the replication itself is ready: its page has the button
                    st.session_state.cdc_problem = redact(str(e), settings.dsn, settings.kind)
            opened(plan["name"])
            _forget()
            st.rerun()


def _log_options(settings: Settings, plan: dict) -> dict:
    """What only some sources have a setting for."""
    source = logs.of(settings)
    return ({"log_limit": parse_size(plan["log_limit"])} if source.SAVES_LOG else {}) | (
        {} if source.LOGS_ALL_CHANGES else {"copy_again_s": parse_duration(plan["copy_again"])})


def _go(step: int | None) -> None:
    """Open a step; None closes the setup."""
    st.session_state.cdc_step = step
    if step in (None, 0):
        for key in ("cdc_checks", "cdc_unlogged"):     # look at the database again
            st.session_state.pop(key, None)
    st.rerun()


def _seed(plan: dict, name: str, value=None) -> str:
    """The key of the widget for plan[name], filled in from the plan when its step is opened again."""
    key = f"cdc_{name}"
    if key not in st.session_state:
        st.session_state[key] = plan[name] if value is None else value
    return key


def _name(settings: Settings, plan: dict) -> bool:
    """What the replication is called. Returns whether it can be."""
    if plan.get("again"):
        st.markdown(f"**{plan['name']}**")
        return True
    typed = st.text_input("Name", key=_seed(plan, "name"), help="To tell replications apart, such as backup or s3. Copies of any "
                          "but “main” are listed under this name on the other pages.").strip()
    try:
        workspaces.check_name(typed)
        if typed in replications.active(settings):
            raise ValueError(f"There is already a replication called {typed}")
    except ValueError as error:
        st.error(str(error))
        return False
    if typed != plan["name"]:                   # the default folder has the name in it
        if plan["folder"] == str(workspaces.workspace(settings, plan["name"]).warehouse):
            plan["folder"] = ""
            st.session_state.pop("cdc_folder", None)
        st.session_state.pop("cdc_s3_checked", None)
        plan["name"] = typed
    return True


def _tables(settings: Settings, tables: list[str], plan: dict) -> bool:
    """Step 1: is the database ready, and which tables. Every step returns whether the next one may open."""
    if "cdc_checks" not in st.session_state:
        try:
            st.session_state.cdc_checks = CDC(settings).check(tables)
        except Exception as e:
            show_error(e, settings)
            return False
    checks = st.session_state.cdc_checks
    per_table = {c.name.removeprefix("table "): c for c in checks if c.name.startswith("table ")}
    # Whether each table can be read, with the right on its schema, is in the table's own check, so one that can't doesn't hold up the others.
    server = [c for c in checks if not c.name.startswith("table ") and not c.skipped and c.group != TABLES]
    good = [t for t in tables if t in per_table and per_table[t].ok]
    for c in server:
        if not c.ok:
            st.error(f"**{c.name}:** {c.detail}")
        elif c.warning:
            st.warning(f"**{c.name}:** {c.warning}")
    server_ready = all(c.ok for c in server)
    refused = {t: c for t, c in per_table.items() if not c.ok}
    if good:
        if server_ready:
            st.success("This database is ready for replication")
        plan["tables"] = st.multiselect("Tables to replicate", good,
                                        key=_seed(plan, "tables", [t for t in plan["tables"] if t in good]))
    else:
        plan["tables"] = []
        st.info(f"Found {counted(len(refused), 'table')}, but none can be replicated yet. The reasons are below.")
    if refused:
        _refused_tables(refused)
    for table in plan["tables"]:
        if per_table[table].warning:
            st.warning(f"**{table}:** {per_table[table].warning}")
    _explain_whole_rows(settings, plan["tables"])
    if (refused or not server_ready) and st.button("Check again"):
        _go(0)
    return bool(plan["tables"]) and server_ready


def _whole_row_tables(settings: Settings, tables: list[str]) -> list[str]:
    """Those of the tables whose settings in the source the first snapshot will change (see changes.Table.needs_full)."""
    source = logs.of(settings)
    with source.connect(settings) as conn:
        return [t for t in tables if source.describe_table(conn, settings.schema, t).needs_full]


def _explain_whole_rows(settings: Settings, tables: list[str]) -> None:
    """Say what happens with chosen tables that have no usable primary key. Nothing for the others."""
    try:
        found = _whole_row_tables(settings, tables) if tables else []
    except Exception as error:
        show_error(error, settings)
        return
    if found:
        st.caption(f"No primary key needed for {', '.join(found)}: pg2lake compares complete rows instead. For that, the "
                   "last step turns on a setting that makes Postgres write the old row to its log too.")


def _refused_tables(refused: dict[str, Check]) -> None:
    """The tables that can't be replicated, and why."""
    st.markdown("**Can't be replicated yet**")
    st.dataframe(pd.DataFrame([{"table": t, "why": c.detail} for t, c in refused.items()]),
                 hide_index=True, width="stretch")


def _format(settings: Settings, tables: list[str], plan: dict) -> bool:
    """Step 2: the format of the copies."""
    st.radio("Format", ["Iceberg (Parquet files)"])
    st.caption("Plain files (" + ", ".join(f.label for f in FORMATS.values()) + ") have no safe way to replace part of a "
               "table, so they are full copies only: use the Convert page.")
    return True


def _destination(settings: Settings, tables: list[str], plan: dict) -> bool:
    """Step 3: where the copies go."""
    before = plan["destination"]
    plan["destination"] = st.radio("Destination", list(PLACES), key=_seed(plan, "destination"), format_func=PLACES.get,
                                   horizontal=True)
    if plan["destination"] != before:           # each place has its own sensible interval and file size
        seconds, size = DESTINATIONS[plan["destination"]]
        plan["every"], plan["size"] = next(k for k in INTERVALS if parse_duration(k) == seconds), size
        st.session_state.pop("cdc_every", None), st.session_state.pop("cdc_size", None)
    if plan["destination"] == "s3":
        return _s3_destination(settings, plan)
    plan["folder"] = folder_input("Folder", _seed(plan, "folder", plan["folder"] or str(settings.warehouse)),
                                  help="On the computer pg2lake runs on. The list of snapshots and the change log stay in "
                                       f"{settings.warehouse}.")
    try:
        folder = resolve_folder(settings, plan["folder"])
        check_unused(settings, folder, plan["tables"])
    except ValueError as error:
        st.error(str(error))
        return False
    st.caption(f"Tables go to `{folder / settings.namespace}`" + ("." if folder.exists() else ". The folder will be created."))
    return True


def _folder_text(plan: dict) -> str:
    """The folder of the chosen destination, as typed."""
    return s3.typed(plan["s3_folder"]) if plan["destination"] == "s3" else plan["folder"]


def _s3_destination(settings: Settings, plan: dict) -> bool:
    """Step 3 for S3. The bucket is only asked when the address or the login changes, or for another try."""
    s3_login("cdc_s3_login")
    plan["s3_folder"] = st.text_input("Folder in S3", key=_seed(plan, "s3_folder"), placeholder="s3://bucket/folder",
                                      help="The bucket must exist. A folder for the schema and table is added. The "
                                           f"list of snapshots and the change log stay in {settings.warehouse}.")
    st.caption("Changing one row uploads its whole file again, so small files and a longer interval cost less.")
    if not plan["s3_folder"].strip():
        return False
    asked = (plan["s3_folder"], tuple(plan["tables"]), version())
    if st.session_state.get("cdc_s3_checked", (None,))[0] != asked:
        try:
            folder = resolve_folder(settings, _folder_text(plan))
            with st.spinner("Checking the bucket…"):
                check_unused(settings, folder, plan["tables"])
                prepare(folder)
            st.session_state.cdc_s3_checked = asked, ""
        except Exception as error:
            st.session_state.cdc_s3_checked = asked, s3.explain(error) or str(error)
    if problem := st.session_state.cdc_s3_checked[1]:
        st.error(problem)
        if st.button("Try again", key="cdc_s3_again"):
            st.session_state.pop("cdc_s3_checked")
            st.rerun()
        return False
    st.caption(f"Tables go to `{resolve_folder(settings, _folder_text(plan))}/{settings.namespace}`.")
    return True


def _schedule(settings: Settings, tables: list[str], plan: dict) -> bool:
    """Step 4: how often to take a snapshot, and file settings."""
    plan["every"] = st.selectbox("Take a snapshot", list(INTERVALS), key=_seed(plan, "every"),
                                 format_func=INTERVALS.get)
    c1, c2 = st.columns(2)
    plan["retention"] = c1.text_input("Keep past data for", key=_seed(plan, "retention"),
                                      help="How long the data of a scheduled snapshot can be opened (e.g. 30m, 1h, 1d). "
                                           "Longer needs more disk space: each snapshot rewrites the files it changes.")
    plan["size"] = c2.text_input("Target file size", key=_seed(plan, "size"),
                                 help="Changing one row rewrites its whole file, so smaller files make updates cheaper.")
    if not _log_settings(settings, plan):
        return False
    try:
        if parse_duration(plan["retention"]) < 0 or min(parse_size(plan["size"]), parse_size(plan["log_limit"])) <= 0:
            raise ValueError
    except ValueError:
        st.error("Use a time like 30m or 1h, and a size like 64MB.")
        return False
    return True


def _log_settings(settings: Settings, plan: dict) -> bool:
    """The part of step 4 for a source that deletes its log by age, or doesn't log everything."""
    source = logs.of(settings)
    if source.SAVES_LOG:
        plan["log_limit"] = st.text_input(LOG_LIMIT, key=_seed(plan, "log_limit"), help=LOG_LIMIT_HELP)
        st.caption(f"{LABELS[settings.kind]} deletes its log by age, so changes are saved on this computer until they are applied.")
    try:
        unlogged = _changed_unlogged(settings, plan["tables"])
    except Exception as error:
        show_error(error, settings)
        return False
    if unlogged:
        plan["copy_again"] = st.selectbox(COPY_AGAIN_EVERY, list(COPY_AGAIN), key=_seed(plan, "copy_again"), format_func=COPY_AGAIN.get)
        st.caption(source.TEXTS.unlogged)
    return True


def _changed_unlogged(settings: Settings, tables: list[str]) -> bool:
    """CDC.changed_unlogged, asked once for these tables."""
    if st.session_state.get("cdc_unlogged", (None,))[0] != tables:
        st.session_state.cdc_unlogged = tables, CDC(settings).changed_unlogged(tables)
    return st.session_state.cdc_unlogged[1]


def _snapshot(settings: Settings, tables: list[str], plan: dict) -> bool:
    """Step 5: what will happen, and what it does to the database."""
    from ...copies.lakehouse import list_tables

    folder = resolve_folder(settings, _folder_text(plan))
    st.markdown(f"- **Name:** {plan['name']}\n- **Tables:** {', '.join(plan['tables'])}\n- **Format:** Iceberg\n"
                f"- **Destination:** {PLACES[plan['destination']]}, `{folder}`\n"
                f"- **Snapshots:** {INTERVALS[plan['every']].lower()}")
    st.warning(logs.of(settings).TEXTS.creates)
    if changed := _whole_row_tables(settings, plan["tables"]):
        st.info(f"It also sets `REPLICA IDENTITY FULL` on {', '.join(changed)}. No data changes, but updates and deletes on "
                "those tables write more to Postgres's log. **Stop replicating** puts the setting back.")
    exist = sorted(set(plan["tables"]) & set(list_tables(settings)))
    plan["replace"] = False
    if exist:
        plan["replace"] = st.checkbox(f"Replace the existing Iceberg tables: {', '.join(exist)}",
                                      help="Other copies, such as Parquet, are not touched.")
    plan["start"] = st.checkbox("Start the schedule right after the first snapshot", key=_seed(plan, "start"),
                                help="It runs in the background, also when this page is closed.")
    st.caption(AFTER_A_RESTART)
    return not exist or plan["replace"]
