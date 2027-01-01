"""The Replication page: every replication of the connection and, for the one that is opened, whether it is running, its
schedule, how long history is kept, and the source's log.

It is the same page for every kind of source: what they call things and what only some of them have comes from their log
modules (sources/logs.py).

The setup steps are in replication_setup.py. The schedule runs as a process of its own (cdc/background.py), never
inside the interface: replication must not stop because a browser tab was closed.
"""

import os
import shlex
import time

import pandas as pd
import streamlit as st

from ... import sources
from ...cdc import CDC, background, history, out_of_date, replications, state
from ...cdc.batch import LoggedChange
from ...cdc.main import UsedElsewhere
from ...connection import workspaces
from ...connection.config import DEFAULT_KIND, Settings, redact
from ...copies.catalog import is_s3
from ...doctor.health import parse_size
from ...formatting import counted, duration_label, human, local_time, shorten, time_ago
from ...query.runner import target_label
from ...sources import logs
from ..parts.s3_login import s3_trouble
from ..parts.utils import PAGE_VIEW_KEY, duration_select, figures, show_error, table_with_button
from . import replication_copy_again, replication_move, replication_setup
from .change_details import LABELS

STATUS = {replications.RUNNING: "✓ running", replications.STOPPED: "Not running", replications.INTERRUPTED: "Interrupted",
          replications.FAILED: "✗ last run failed",
          replications.UNFINISHED: "First snapshot not finished", replications.LOST: "✗ log lost: copy again",
          replications.ELSEWHERE: "✗ used by another copy"}
EVERY_CHOICES = list(replication_setup.INTERVALS)
RETENTION_CHOICES = ["1h", "6h", "1d", "7d", "30d"]
HISTORY_CHOICES = ["1d", "7d", "30d", "90d", "365d"]
WAITING_SHOWN = 200


def render(settings: Settings, tables: list[str]) -> None:
    """The list of replications, one of them, or the setup of a new one."""
    st.title("Replication")
    try:
        logs.of(settings)
    except ImportError as error:                         # a package for this kind of source isn't installed
        st.error(str(error))
        return
    if st.session_state.get("cdc_step") is not None:
        replication_setup.render(settings, tables, _open)
        return
    found = replications.active(settings)
    opened = st.session_state.get(PAGE_VIEW_KEY)
    if opened in found:
        st.button("All replications", icon=":material/arrow_back:", on_click=_open, args=(None,))
        _one(found[opened], tables)
    elif found:
        _list(settings, tables)
    else:
        st.caption(replication_setup.what_it_does(settings))
        replication_setup.start_button(tables, "Set up replication")


def _open(name: str | None) -> None:
    """Show one replication; None goes back to the list."""
    st.session_state[PAGE_VIEW_KEY] = name


def _list(settings: Settings, tables: list[str]) -> None:
    """Every replication with its status. The texts are kept short, or the buttons at the end would be out of view."""
    found, problem = replications.listing(settings)
    texts = logs.of(settings).TEXTS
    held = [r.held_bytes for r in found if r.held_bytes is not None]
    figures({"Replications": str(len(found)), "Running": str(sum(r.status == replications.RUNNING for r in found)),
             "Need attention": str(sum(bool(r.warnings) or r.status not in (replications.RUNNING, replications.STOPPED) for r in found)),
             texts.kept: human(max(held)) if held else "—"},
            {"Running": "Those whose schedule is running", texts.kept: texts.kept_help})
    if problem:
        st.error(f"{_source(settings)} can't be asked about them: {problem}")
    clicked = table_with_button([{
        "name": r.name, "status": STATUS[r.status] + (" · warning" if r.warnings else ""), "tables": shorten(", ".join(r.tables), 30),
        "destination": shorten(r.folder, 36) if r.destination == "s3" else "This computer", "every": duration_label(r.every_s),
        "last checked": time_ago(r.last_run) if r.last_run else "—",
        "log waiting": "—" if r.held_bytes is None else human(r.held_bytes)} for r in found], "Open", key="replication_list")
    if clicked is not None:
        _open(found[clicked].name)
        st.rerun()
    replication_setup.start_button(tables, "New replication")


def _source(settings: Settings) -> str:
    """What the kind of database is called."""
    return sources.LABELS[settings.kind]


def _one(settings: Settings, tables: list[str]) -> None:
    """One replication. `settings` are those of its workspace."""
    name = workspaces.name_of(settings)
    st.subheader(name)
    pipeline = state.load(settings.warehouse)
    if pipeline.state == "replicating":
        _status(settings, pipeline)
        return
    if pipeline.needs_new_copy:
        if state.locked(settings.warehouse):
            st.info("The tables are being copied again. Until the new copies are complete, the present ones can be read.")
            return
        replication_copy_again.section(settings, pipeline, pipeline.needs_new_copy)
        _stop_replicating(settings)
        return
    st.warning("The first snapshot is still being taken, or was interrupted. If it was, set this replication up again: "
               "what is left of it is removed first.")
    replication_setup.start_button(tables, "Set it up again", name)
    _stop_replicating(settings)


def _status(settings: Settings, pipeline: state.Pipeline) -> None:
    """The page of a replication that is set up."""
    copies = "" if workspaces.name_of(settings) == workspaces.MAIN else (
        f" Other pages show them as **{target_label(workspaces.target_of(settings))}**.")
    st.caption(f"Iceberg copies of {counted(len(pipeline.tables), 'table')}, kept up to date from {_source(settings)}'s log, "
               f"in `{pipeline.folder or settings.warehouse}`.{copies}")
    broken = replication_copy_again.reason(pipeline, _now(settings)[0])
    _live(settings, broken)
    moving = replication_move.progress(settings, pipeline)
    if broken and moving is None:
        replication_copy_again.section(settings, pipeline, broken)
    if is_s3(pipeline.folder) and pipeline.last_error:
        s3_trouble(pipeline.last_error["message"], "replication_s3_login")
    if moving is None or moving.unfinished:         # after the switch, the move itself restarts the schedule
        _start_or_stop(settings)
    if problem := st.session_state.pop("cdc_problem", None):
        st.error(problem)
    if message := st.session_state.pop("cdc_message", None):
        st.success(message)
    _settings_form(settings, pipeline)
    if moving is None:
        replication_move.section(settings, pipeline)
    _log(settings)
    if not broken and moving is None:
        replication_copy_again.by_hand(settings, pipeline)
    _stop_replicating(settings)


def _now(settings: Settings) -> tuple[dict | None, str]:
    """(CDC.status(), or None if the source can't be asked, and why not)."""
    try:
        return CDC(settings).status(look_in_tables=False), ""
    except Exception as error:
        return None, redact(str(error), settings.dsn, settings.kind)


@st.fragment(run_every=5)
def _live(settings: Settings, broken: str) -> None:
    """The numbers, asked again every 5 seconds without rerunning the page. `broken` is what the page says about a new copy: if that
    changes, the whole page is drawn again."""
    pipeline = state.load(settings.warehouse)
    if pipeline is None:
        st.info("Replication was stopped.")
        return
    now, problem = _now(settings)
    if now and bool(replication_copy_again.reason(pipeline, now)) != bool(broken):
        st.rerun()
    if problem:
        st.error(f"Can't read the current state: {problem}")
    running = state.runner_active(settings.warehouse)
    latest = next(iter(history.snapshots(settings.warehouse, limit=1)), None)
    figures({
        "Schedule": "Running" if running else "Not running",
        "Last checked": time_ago(pipeline.last_run["at"]) if pipeline.last_run else "—",
        "Last snapshot": time_ago(latest.captured_at) if latest else "—",
        "Log since last run": human(now["behind_bytes"]) if now else "—",
    }, {
        "Schedule": f"A snapshot every {duration_label(pipeline.every_s)}",
        "Last checked": f"When {_source(settings)}'s log was last read, whether or not anything had changed",
        "Last snapshot": local_time(latest.captured_at) if latest else None,
        "Log since last run": f"How much {_source(settings)} has written to its log since then. {logs.of(settings).TEXTS.since}",
    })
    if now and now["read_elsewhere"]:
        st.error("Another copy of this project has gone on with this replication, on another computer or before a backup was put back. "
                 "Nothing is captured here any more. Use the newest copy.")
    if is_s3(pipeline.folder) and pipeline.last_run:
        moved = pipeline.last_run["tables"].values()
        st.caption(f"The last run sent {human(sum(t['bytes_written'] for t in moved))} to S3 and read about "
                   f"{human(sum(t.get('bytes_read', 0) for t in moved))} from it.")
    if pipeline.last_error and not broken:
        st.error(f"The last run failed ({time_ago(pipeline.last_error['at'])}): {pipeline.last_error['message'].rstrip('.')}."
                 f"{_meanwhile(settings, now, running) if now else ''}")
    if not broken:
        for warning in now["log_warnings"] if now else ():
            st.warning(warning)
    _to_copy_again(pipeline)


def _meanwhile(settings: Settings, now: dict, running: bool) -> str:
    """What happens to new changes after a run that failed."""
    if now["limit_bytes"] is None:
        return f" Until a run works, {_source(settings)} keeps its log: {human(now['held_bytes'])} so far."
    saved = f" Changes saved on this computer take {human(now['saved_bytes'])} of the {human(now['limit_bytes'])} they may."
    return saved + (" If the problem is solved, stop the schedule and start it again." if running else "")


def _to_copy_again(pipeline: state.Pipeline) -> None:
    """Tables that something changed without a trace in the log. The schedule copies them again by itself."""
    if not pipeline.out_of_date:
        return
    st.markdown("**To be copied again**")
    st.dataframe(pd.DataFrame([{
        "table": t, "out of date since": local_time(m["since"]), "why": m["why"],
        "copied again": f"after {local_time(when)}" if (when := out_of_date.not_before(pipeline, t)) > time.time() else "in the next run",
        **({"last try failed": m["error"]} if m["error"] else {})} for t, m in pipeline.out_of_date.items()]), hide_index=True, width="stretch")
    st.caption("The database didn't log what changed in them. The schedule copies them again by itself, "
               f"each at most once every {duration_label(pipeline.copy_again_s)}.")


def _start_or_stop(settings: Settings) -> None:
    """The button for the scheduled run."""
    running = state.runner_active(settings.warehouse)
    if not running:
        st.caption("Nothing is captured until you start the schedule or take a snapshot yourself on the Snapshots page.")
    if not st.button("Stop the schedule" if running else "Start the schedule", type="secondary" if running else "primary"):
        return
    try:
        if running:
            with st.spinner("Finishing the current capture…"):
                stopped = background.stop(settings)
            st.session_state.cdc_message = (f"The schedule is stopped. {logs.of(settings).TEXTS.stopped}"
                                            if stopped else "It will stop when the current capture is done.")
        else:
            with st.spinner("Starting…"):
                background.start(settings)
            st.session_state.cdc_message = f"The schedule is running, also when this page is closed. {replication_setup.AFTER_A_RESTART}"
    except Exception as error:
        show_error(error, settings)
        return
    st.rerun()


def _settings_form(settings: Settings, pipeline: state.Pipeline) -> None:
    """How often to take snapshots, and how long to keep what."""
    with st.expander("Snapshot settings"), st.form("cdc_settings", border=False):
        first, second, third = st.columns(3)
        with first:
            every = duration_select("Take a snapshot every", EVERY_CHOICES, pipeline.every_s, "cdc_set_every")
        with second:
            retention = duration_select(
                "Keep past data for", RETENTION_CHOICES, pipeline.retention_s, "cdc_set_retention",
                "How long the rows of a scheduled snapshot can be opened. Longer needs more disk space: each "
                "snapshot rewrites the files it changes. Manual snapshots are kept until you delete them.")
        with third:
            keep_history = duration_select(
                "Keep the change log for", HISTORY_CHOICES, pipeline.history_s, "cdc_set_history",
                "How long snapshots and changes stay listed. The log holds old values, also of deleted rows.")
        options = _log_settings(settings, pipeline)
        if not st.form_submit_button("Save"):
            return
    try:
        if (text := options.pop("limit", None)) is not None:
            options["log_limit"] = _size(text)
        CDC(settings).configure(every, retention, keep_history, **options)
    except Exception as error:
        show_error(error, settings)
        return
    st.session_state.cdc_message = "Saved. A running schedule uses the new settings straight away."
    st.rerun()


def _log_settings(settings: Settings, pipeline: state.Pipeline) -> dict:
    """The settings that only some sources have, as chosen: `copy_again_s`, `watch_sessions_s`, and `limit` as text if it was changed."""
    source, out = logs.of(settings), {}
    first, second, third = st.columns(3)
    if source.SAVES_LOG:
        now = human(pipeline.log_limit)
        typed = first.text_input(replication_setup.LOG_LIMIT, now, key="cdc_set_log_limit", help=replication_setup.LOG_LIMIT_HELP)
        if typed.strip() != now:                         # shown rounded, so only a new one is saved
            out["limit"] = typed
    if pipeline.cascades:
        with second:
            out["copy_again_s"] = duration_select(replication_setup.COPY_AGAIN_EVERY, list(replication_setup.COPY_AGAIN),
                                                  pipeline.copy_again_s, "cdc_set_copy_again", source.TEXTS.unlogged)
    if source.CAN_HIDE_CHANGES:
        with third:
            out["watch_sessions_s"] = duration_select(replication_setup.WATCH_SESSIONS_EVERY, replication_setup.WATCH_SESSIONS,
                                                      pipeline.watch_sessions_s, "cdc_set_watch_sessions", replication_setup.WATCH_SESSIONS_HELP)
    return out


def _size(text: str) -> int:
    """A size the user typed, in bytes."""
    try:
        return parse_size(text)
    except ValueError:
        raise ValueError(f"{text.strip() or 'Nothing'} isn't a size. Use one like 2GB.") from None


def _log(settings: Settings) -> None:
    """Where pg2lake is in the source's log, and what is waiting there."""
    texts = logs.of(settings).TEXTS
    with st.expander(f"{_source(settings)}'s log ({texts.log})"):
        st.caption(texts.about)
        _log_positions(settings)
        if st.button("Show the changes waiting", help="Only looks: nothing is applied"):
            _waiting_changes(settings)


@st.fragment(run_every=5)
def _log_positions(settings: Settings) -> None:
    """How far the source has written and pg2lake has read. Refreshes by itself, like the numbers at the top."""
    if state.load(settings.warehouse) is None:
        return
    try:
        now = CDC(settings).status(look_in_tables=False)
    except Exception as error:
        show_error(error, settings)
        return
    kept = [("Kept on the server for pg2lake", human(now["held_bytes"])), ("Replication slot", f"{now['slot']} ({now['slot_state']})"),
            ("Publication", now["publication"])] if now["limit_bytes"] is None else [
                ("Saved on this computer", f"{human(now['saved_bytes'])} of the {human(now['limit_bytes'])} it may take"),
                ("Saving changes", now["slot_state"])]
    st.dataframe(pd.DataFrame([
        (f"{_source(settings)} has written up to", now["server_position"]),
        ("pg2lake has applied up to", now["position"]),
        ("Log since last run", human(now["behind_bytes"])),
        *kept,
    ], columns=["", "value"]), hide_index=True, width="stretch")


def _waiting_changes(settings: Settings) -> None:
    """Changes that are in the log but not in the copies yet."""
    try:
        with st.spinner("Reading the log…"):
            waiting = CDC(settings).pending(WAITING_SHOWN)
    except Exception as error:
        show_error(error, settings)
        return
    if not waiting:
        st.info("Nothing is waiting: the copies have every change to the replicated tables.")
        return
    st.dataframe(pd.DataFrame([{
        "committed at": local_time(change.entry.commit_time_us / 1e6), "table": table, "change": LABELS[change.operation],
        "row": _row_text(change), "transaction": change.entry.transaction_id or None,
        "position": logs.of(settings).position_text(change.entry.lsn)} for table, change in waiting]), hide_index=True, width="stretch")
    if len(waiting) >= WAITING_SHOWN:
        st.caption(f"The oldest {WAITING_SHOWN} are shown.")


def _row_text(change: LoggedChange) -> str:
    """Which row a waiting change is about: its key or, without a primary key, its first values."""
    if change.key:
        return ", ".join(change.key)
    values = change.after.values if change.after else change.before_sent
    return shorten(", ".join("NULL" if v is None else str(v) for v in values or ()))


def _stop_replicating(settings: Settings) -> None:
    """Running it elsewhere, and removing replication altogether."""
    with st.expander("Run the schedule yourself"):
        st.caption("To run it as a service or on another terminal, stop the schedule here and use this command.")
        st.code(run_command(settings), language="bash", wrap_lines=True)
        if is_s3(state.load(settings.warehouse).folder):
            st.caption("It needs an S3 login that stays valid. One from `aws login` ends after some hours: use an access key "
                       "or a role for something that runs all the time.")
    with st.expander("Stop replicating"):
        removes = ("Removes the replication slot. The publication stays, because pg2lake didn't make it."
                   if state.load(settings.warehouse).ready_made else logs.of(settings).TEXTS.removes)
        st.caption(f"{removes} The Iceberg tables, snapshots and change "
                   "log stay, no longer updated. Other replications go on.")
        sure, force = st.checkbox("I understand that starting again needs a new first snapshot"), False
        used_elsewhere = f"used_elsewhere_{settings.warehouse}"
        if st.session_state.get(used_elsewhere):
            st.warning("Another copy of this project has gone on with this replication, on another computer or before a backup was "
                       "put back. Removing it here would end it there too.")
            force = st.checkbox("That copy no longer exists. Remove the replication anyway")
            sure = sure and force
        if st.button("Stop replicating", disabled=not sure):
            try:
                state.refuse_newer(state.load(settings.warehouse))         # before the schedule is stopped: we couldn't start it again
                if state.runner_active(settings.warehouse):
                    background.stop(settings)
                CDC(settings).drop(force)
            except UsedElsewhere:
                st.session_state[used_elsewhere] = True
                st.rerun()
            except Exception as error:
                show_error(error, settings)
                return
            st.session_state.pop(used_elsewhere, None)
            _open(None)
            st.rerun()


def run_command(settings: Settings) -> str:
    """The terminal command that keeps this pipeline running. It asks for the password (-W) instead of
    showing it."""
    url, has_password = sources.get(settings.kind).public_url(settings.dsn)
    kind = "" if settings.kind == DEFAULT_KIND else f" --kind {settings.kind}"
    profile = f"AWS_PROFILE={shlex.quote(name)} " if (name := os.environ.get("AWS_PROFILE")) else ""
    name = workspaces.name_of(settings)
    which = "" if name == workspaces.MAIN else f" --replication {name}"
    return (f"{profile}pg2lake cdc run{which}{kind} --url {shlex.quote(url)} --schema {shlex.quote(settings.schema)} "
            f"--home {shlex.quote(str(settings.home))}{' -W' if has_password else ''}")
