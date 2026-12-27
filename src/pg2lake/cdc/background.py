"""Starts and stops the scheduled `cdc run` as a process of its own.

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
from . import state

COMMAND = "import sys; from pg2lake.cli.main import main; main(['cdc', 'run', '--replication', sys.argv[1]])"
START_TIMEOUT_S = 20
STOP_TIMEOUT_S = 15


def output_file(settings: Settings) -> Path:
    """Where the background process writes what it does."""
    return settings.warehouse / "cdc-run.log"


def start(settings: Settings) -> None:
    """Start the scheduled run and wait until it is working. Does nothing if one is running already."""
    if state.runner_active(settings.warehouse):
        return
    state.clear_stop_request(settings.warehouse)
    with output_file(settings).open("w") as output:
        # The connection goes through the environment, because arguments are visible in `ps`.
        process = subprocess.Popen([sys.executable, "-c", COMMAND, workspaces.name_of(settings)],
                                   env={**os.environ, **to_environment(workspaces.project(settings))},
                                   stdin=subprocess.DEVNULL, stdout=output, stderr=output, start_new_session=True)
    deadline = time.monotonic() + START_TIMEOUT_S
    while time.monotonic() < deadline:
        if state.runner_active(settings.warehouse):
            return
        if process.poll() is not None:
            break
        time.sleep(0.2)
    message = redact(output_file(settings).read_text().strip(), settings.dsn, settings.kind)
    raise RuntimeError(f"The scheduled run didn't start. {message[-500:]}")


def stop(settings: Settings) -> bool:
    """Ask the scheduled run to end after its current capture. False if it is still busy with that."""
    state.request_stop(settings.warehouse)
    deadline = time.monotonic() + STOP_TIMEOUT_S
    while time.monotonic() < deadline:
        if not state.runner_active(settings.warehouse):
            return True
        time.sleep(0.2)
    return False
