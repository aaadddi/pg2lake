"""Whoever waits for the replicated tables gets a turn between two captures of the schedule. No server needed."""

import subprocess
import sys
import threading
import time

import pytest

from pg2lake.cdc import CDC, background, state
from pg2lake.connection.config import make_settings


@pytest.fixture
def settings(tmp_path):
    """Of a database that is never asked for anything."""
    s = make_settings("postgresql://nobody@127.0.0.1:1/none", home=str(tmp_path))
    s.warehouse.mkdir(parents=True, exist_ok=True)
    return s


def test_captures_that_follow_each_other_leave_a_turn(settings, monkeypatch):
    """Each capture takes longer than the interval, so the next one is always due already."""
    cdc, captures = CDC(settings), []

    def capture():
        with state.lock(settings.warehouse, 5):
            captures.append(time.sleep(0.3))
        return {}

    monkeypatch.setattr(cdc, "_pipeline", lambda: None)
    monkeypatch.setattr(cdc, "run_once", capture)
    schedule = threading.Thread(target=cdc.start)
    schedule.start()
    try:
        deadline = time.monotonic() + 10
        while not captures:                                          # start() itself holds the lock for a moment before that
            assert schedule.is_alive() and time.monotonic() < deadline, "there was no capture"
            time.sleep(0.01)
        for _ in range(8):
            while not state.is_held(settings.warehouse / "cdc.lock"):
                time.sleep(0.01)
            with state.lock(settings.warehouse, 1):              # Busy if the end of this capture was missed
                pass
    finally:
        cdc.stop()
        schedule.join()
    assert len(captures) >= 8


def test_a_move_that_does_not_begin_is_reported(settings, monkeypatch):
    """Its process runs, but there is no record of a move: that isn't a success."""
    process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    monkeypatch.setattr(background, "_launch", lambda *_, **__: process)
    monkeypatch.setattr(background, "MOVE_START_TIMEOUT_S", 0.5)
    try:
        with pytest.raises(RuntimeError, match="hasn't begun yet"):
            background.start_move(settings, "/nowhere", 1, False)
    finally:
        process.kill(), process.wait()
