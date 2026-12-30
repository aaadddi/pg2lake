"""Starts and stops the scheduled `cdc run`, and moves to another folder, as processes of their own.

Every replication has its own, so one that has trouble doesn't hold up the others. It must outlive the interface: a closed browser tab or a restarted interface may not stop replication.
It ends when stop() is called, when CDC is removed, on an error a retry can't fix, or with the computer.
"""

import os
import subprocess
import sys
import time
from pathlib import Path

from ..connection import workspaces
from ..connection.config import Settings, redact, to_environment
from . import move_record, state

COMMAND = "import sys; from pg2lake.cli.main import main; main(['cdc', *sys.argv[1:]])"
ORIGIN = "background"                # state.ORIGIN_VARIABLE of a schedule that start() began
START_TIMEOUT_S = 20
MOVE_START_TIMEOUT_S = 60            # longer than a move waits for a capture to end (move.LOCK_WAIT_S)
STOP_TIMEOUT_S = 15
RESTART_TIMEOUT_S = 300
END_TIMEOUT_S = 60                   # for a run that has decided to end: it only has to close what is open


def output_file(settings: Settings) -> Path:
    """Where the background process writes what it does."""
    return settings.warehouse / "cdc-run.log"


def _launch(settings: Settings, output: Path, *arguments: str, **variables: str) -> subprocess.Popen:
    """Run `pg2lake cdc ...` for this replication as a process that outlives this one."""
    with output.open("w") as file:
        # The connection goes through the environment, because arguments are visible in `ps`.
        return subprocess.Popen([sys.executable, "-c", COMMAND, *arguments, "--replication", workspaces.name_of(settings)],
                                env={**os.environ, **to_environment(workspaces.project(settings)), **variables},
                                stdin=subprocess.DEVNULL, stdout=file, stderr=file, start_new_session=True)


def _said(settings: Settings, output: Path) -> str:
    """The end of what a process wrote, without the password."""
    return redact(output.read_text().strip(), settings.dsn, settings.kind)[-500:]


def start(settings: Settings) -> None:
    """Start the scheduled run and wait until it is working. Does nothing if one is running already."""
    if state.runner_active(settings.warehouse):
        return
    state.clear_stop_request(settings.warehouse)
    process = _launch(settings, output_file(settings), "run", **{state.ORIGIN_VARIABLE: ORIGIN})
    deadline = time.monotonic() + START_TIMEOUT_S
    while time.monotonic() < deadline:
        if state.runner_active(settings.warehouse):
            return
        if process.poll() is not None:
            break
        time.sleep(0.2)
    raise RuntimeError(f"The scheduled run didn't start. {_said(settings, output_file(settings))}")


def stop(settings: Settings, timeout_s: float = STOP_TIMEOUT_S) -> bool:
    """Ask the scheduled run to end after its current capture. False if it is still busy with that."""
    state.request_stop(settings.warehouse)
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if not state.runner_active(settings.warehouse):
            return True
        time.sleep(0.2)
    return False


def withdraw_stop(settings: Settings) -> None:
    """After a stop() that returned False: let the scheduled run go on after all. Even if it is ending already, which can take long, it
    looks once more at the end (CDC._ends). Only if it was past that, it ends, and is started again here."""
    with state.deciding(settings.warehouse):
        state.clear_stop_request(settings.warehouse)
        if state.noted_running(settings.warehouse) and state.runner_active(settings.warehouse):
            return
    deadline = time.monotonic() + END_TIMEOUT_S
    while state.runner_active(settings.warehouse):
        if time.monotonic() > deadline:
            raise RuntimeError("The schedule was asked to stop and is still ending. Start it again when it has ended.")
        time.sleep(0.2)
    start(settings)


def restart(settings: Settings) -> None:
    """Start the scheduled run again, with what is in this process's environment now, such as an S3 login. Only one that
    start() began and that is running: one in a terminal belongs to whoever runs it."""
    origin = settings.warehouse / state.ORIGIN_FILE
    if state.runner_active(settings.warehouse) and origin.exists() and origin.read_text() == ORIGIN:
        if stop(settings, RESTART_TIMEOUT_S):
            start(settings)


def start_move(settings: Settings, folder: str, every_s: float, delete_old: bool) -> None:
    """Move the replication to another folder in a process of its own, and wait until it has begun. How far it is, and how
    it ended, is in move_record."""
    output, began = settings.warehouse / "cdc-move.log", time.time()
    process = _launch(settings, output, "move", f"--folder={folder}", f"--every={every_s}s", *(["--delete-old"] if delete_old else []))
    deadline = time.monotonic() + MOVE_START_TIMEOUT_S
    while time.monotonic() < deadline:
        ended = process.poll()
        found = move_record.load(settings.warehouse)
        if found and found.started_at >= began:
            return
        if ended is not None:
            raise RuntimeError(f"The move didn't start. {_said(settings, output)}")
        time.sleep(0.2)
    raise RuntimeError("The move hasn't begun yet, but its process is still running. Look again in a minute.")
