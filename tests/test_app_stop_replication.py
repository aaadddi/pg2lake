"""Stopping a replication in the interface: the question what should happen to new changes, and the reminder while it doesn't run,
on its page and on the home page. Those marked `live` need the Postgres of test_cdc_postgres.py."""

import os
import time

import pytest
from streamlit.testing.v1 import AppTest
from test_app_cdc import app as page
from test_app_cdc import live
from test_app_recovery import PW, click, folder, headings, interrupted, started  # noqa: F401  (fixtures)
from test_app_recovery import app as home_page
from test_connection_check import silent_postgres
from test_cdc_postgres import FILL, SIMPLE, src  # noqa: F401  (src is a fixture)

from pg2lake.cdc import CDC, background, recovery, state
from pg2lake.cdc.main import UsedElsewhere
from pg2lake.cdc.recovery import FAILED, Outcome
from pg2lake.connection import connections
from pg2lake.connection.config import make_settings
from pg2lake.formatting import plain
from pg2lake.ui.views import home, replication_stop


def paused(name, password=None, ago=72000, **options):
    """A saved connection with a replication that was stopped `ago` seconds ago."""
    c, warehouse = interrupted(name, password, **options)
    state.clear_running(warehouse)
    state.request_stop(warehouse)
    os.utime(warehouse / state.STOP_FILE, (time.time() - ago,) * 2)
    return c, warehouse


def text(at):
    """What the page says."""
    return "\n".join(m.value for m in at.markdown)


def button(at, label):
    """A button, or None."""
    return next((b for b in at.button if b.label == label), None)


# ---------------------------------------------------------------- the home page, without a database

def test_which_ones_are_paused():
    c, warehouse = paused("shop")
    names = lambda: [r.name for r in recovery.paused(c.settings())]  # noqa: E731
    assert names() == ["main"] and not recovery.interrupted(c.settings())
    with state.runner(warehouse):
        assert names() == []                                          # it runs again
    state.clear_stop_request(warehouse)
    assert names() == []                                              # captured 2 hours ago, so cron seems to run it
    p = state.load(warehouse)
    p.last_error = {"at": time.time(), "message": "a column was added"}
    state.save(warehouse, p)
    assert names() == ["main"]                                        # ended with an error
    p.last_error, p.last_run = None, {"at": time.time() - 2 * 86400, "tables": {}}
    state.save(warehouse, p)
    assert names() == ["main"]                                        # nothing runs it any more
    p.last_run = None
    state.save(warehouse, p)
    assert names() == ["main"]                                        # never started
    state.mark_running(warehouse)
    assert names() == [] and recovery.interrupted(c.settings())       # the other list has it
    state.delete(warehouse)
    assert names() == []


@pytest.mark.parametrize("kind, says", [("postgres", "can fill its disk"), ("mysql", "are lost")])
def test_the_home_page_reminds(started, kind, says):  # noqa: F811
    paused("shop", kind=kind)
    at = home_page()
    assert headings(at)[0] == "1 replication is not running" and not button(at, "Start the schedule")
    assert "**Shop:** Paused 20 h ago." in text(at) and says in text(at)
    click(at, "Start again")
    assert [call[:2] for call in started.calls] == [("shop", "main")] and at.success[0].value == "Running again: Shop"


def test_starting_again_from_the_home_page_asks_for_the_password(started):  # noqa: F811
    paused("shop", PW)
    at = click(home_page(), "Start again")
    assert not started.calls and [t.label for t in at.text_input] == ["Shop (Postgres)"]
    at.text_input[0].input("wrong")
    click(at, "Recover")
    assert not started.calls and "wrong password" in [e.value for e in at.error]
    at.text_input[0].input(PW)
    click(at, "Recover")
    assert started.calls == [("shop", "main", True)] and not at.text_input


def test_a_start_that_fails_keeps_the_reminder(started):  # noqa: F811
    paused("shop")
    started.outcomes["shop"] = Outcome(FAILED, "no free slot")
    at = click(home_page(), "Start again")
    assert "no free slot" in at.error[0].value and headings(at)[0] == "1 replication is not running"


def test_interrupted_and_paused_are_listed_apart(started):  # noqa: F811
    interrupted("billing"), paused("shop"), paused("books")
    at = home_page()
    assert headings(at)[:2] == ["1 replication was interrupted", "2 replications are not running"]
    assert "Billing" not in text(at)


def test_how_much_log_is_kept_is_only_asked_where_it_can_be(started, monkeypatch):  # noqa: F811
    asked = []

    def held(settings):
        """Note which database was asked."""
        asked.append(settings.dsn.split("dbname=")[-1].split()[0])
        return {"main": 1_200_000_000}

    monkeypatch.setattr(home, "_held", held)
    paused("shop"), paused("locked", PW)
    archived, _ = paused("old")
    connections.set_archived(archived.id, True)
    at = home_page()
    assert asked == ["shop"] and text(at).count("Log kept by Postgres:") == 1
    assert "**Old:**" in text(at) and "**Locked:**" in text(at)       # the reminder itself needs no database


def test_asking_a_silent_database_ends(tmp_path, monkeypatch):
    """The page stops waiting by itself, but the question would hold a thread and a connection."""
    monkeypatch.setattr(home, "PROBE_SECONDS", 2)
    with silent_postgres() as url:
        settings = make_settings(url, PW, "public", home=tmp_path)
        state.save(settings.warehouse, state.Pipeline({"t": []}, {}, {}, state="replicating"))
        began = time.monotonic()
        assert home._held(settings) == {} and time.monotonic() - began < 8


def test_a_database_that_fails_to_answer_doesnt_break_the_page(started, monkeypatch):  # noqa: F811
    def held(settings):
        """It can't say."""
        raise RuntimeError("no")

    monkeypatch.setattr(home, "_held", held)
    paused("shop")
    assert "Paused 20 h ago." in text(home_page())


def test_why_it_doesnt_run():
    """Read again each time: a capture can be made elsewhere while the page is open, and the first one can fail."""
    c, warehouse = interrupted("shop")
    state.clear_running(warehouse)
    says = lambda: replication_stop.how_long(c.settings())  # noqa: E731
    p = state.load(warehouse)
    p.last_run = None
    state.save(warehouse, p)
    assert says() == "The schedule was never started."
    p.last_error = {"at": time.time() - 7200, "message": "a column was added"}
    state.save(warehouse, p)
    assert says() == "Not running. The last run failed 2 h ago."
    p.last_error, p.last_run = None, {"at": time.time() - 10800, "tables": {}}
    state.save(warehouse, p)
    assert says() == "Not running. Last capture 3 h ago."


def test_ending_one_of_a_newer_version_leaves_its_schedule_running(monkeypatch):
    """This version can't remove it, and couldn't start it again either."""
    c, _ = interrupted("shop")
    newer = state.Pipeline({"t": []}, {}, {})
    newer.unknown = ("of_a_newer_version",)
    monkeypatch.setattr(state, "load", lambda warehouse: newer)
    monkeypatch.setattr(state, "runner_active", lambda warehouse: True)
    monkeypatch.setattr(replication_stop.background, "stop", lambda settings: pytest.fail("the schedule was stopped"))
    with pytest.raises(state.Newer):
        replication_stop._end(c.settings(), False)


# ---------------------------------------------------------------- one replication, without a database

def popup_page(settings):
    """Only the popup of this replication."""
    at = AppTest.from_string("""
import streamlit as st
from pg2lake.ui.views import replication_stop
replication_stop.show_ended()
replication_stop.popup(st.session_state.settings_)
""", default_timeout=30)
    at.session_state["settings_"] = settings
    return at


@pytest.fixture
def stops(monkeypatch):
    """stop() and drop() that only note that they were called."""
    calls = []
    monkeypatch.setattr(background, "stop", lambda settings: calls.append("stop") or True)
    monkeypatch.setattr(state, "runner_active", lambda warehouse: "stop" not in calls)
    monkeypatch.setattr(CDC, "drop", lambda self, force=False: calls.append(("drop", force)) or [])
    return calls


def test_pausing_is_the_first_choice_and_keeps_the_replication(stops):
    c, _ = interrupted("shop")
    at = popup_page(c.settings())
    assert not at.run().button                                        # nothing was asked yet
    at.session_state[replication_stop.ASK] = ("main", replication_stop.STOP)
    at.run()
    assert at.radio[0].value == "Pause" and not stops
    click(at, "Pause")
    assert stops == ["stop"] and not at.button


def test_ending_needs_the_box_ticked(stops):
    c, _ = interrupted("shop")
    at = popup_page(c.settings())
    at.session_state[replication_stop.ASK] = ("main", replication_stop.STOP)
    at.run()
    at.radio[0].set_value("End the replication").run()
    assert button(at, "End the replication").disabled
    at.checkbox[0].check().run()
    click(at, "End the replication")
    assert stops == ["stop", ("drop", False)] and not at.button
    assert "no longer keeps its log" in at.success[0].value


def test_a_capture_that_is_still_busy_doesnt_end_the_replication(stops, monkeypatch):
    c, _ = interrupted("shop")
    monkeypatch.setattr(background, "stop", lambda settings: False)
    at = popup_page(c.settings())
    at.session_state[replication_stop.ASK] = ("main", replication_stop.END)
    at.run()
    at.checkbox[0].check().run()
    click(at, "End the replication")
    assert not stops and "still finishing" in at.error[0].value


def test_one_that_another_copy_uses_asks_again(stops, monkeypatch):
    c, _ = interrupted("shop")

    def drop(self, force=False):
        """Another copy of the project has gone on with it."""
        if not force:
            raise UsedElsewhere("used elsewhere")
        stops.append("forced")

    monkeypatch.setattr(CDC, "drop", drop)
    at = popup_page(c.settings())
    at.session_state[replication_stop.ASK] = ("main", replication_stop.END)
    at.run()
    at.checkbox[0].check().run()
    click(at, "End the replication")
    assert "Another copy" in at.warning[0].value and button(at, "End the replication").disabled
    at.checkbox[1].check().run()
    click(at, "End the replication")
    assert stops[-1] == "forced"


# ---------------------------------------------------------------- with Postgres

@live
def test_stop_pause_start_and_end_with_a_real_schedule(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], every_s=.5)
    s = src.lake.settings
    try:
        at = page(s)
        at.session_state["page_view"] = "main"
        at.run()
        assert "never started" in text(at) and "can fill its disk" in text(at)
        click(at, "Start the schedule")
        deadline = time.time() + 20
        while not state.load(s.warehouse).last_run and time.time() < deadline:
            time.sleep(.1)
        click(at.run(), "Stop the schedule")
        assert state.runner_active(s.warehouse)                       # only asked so far
        click(at, "Pause")
        assert not state.runner_active(s.warehouse) and src.slots() == 1
        assert "Paused" in text(at) and "Log kept by Postgres:" in text(at)
        click(at, "Start again")
        assert state.runner_active(s.warehouse) and "Paused" not in text(at)
        click(at, "Stop the schedule")
        at.radio[0].set_value("End the replication").run()
        next(c for c in at.checkbox if c.key == "cdc_end_sure_popup").check().run()
        next(b for b in at.button if b.key == "cdc_end_popup").click()
        at.run()
        assert not at.exception and not at.error
        assert src.slots() == 0 and not state.runner_active(s.warehouse) and state.load(s.warehouse) is None
        assert "main was ended" in at.success[0].value and button(at, "Set up replication")
    finally:
        background.stop(s)


@live
def test_one_that_is_set_up_again_was_never_paused(src):  # noqa: F811
    """The request that stopped the one before it isn't meant for it."""
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    state.request_stop(src.cdc.settings.warehouse)
    assert replication_stop.how_long(src.cdc.settings).startswith("Paused")
    src.cdc.drop()
    src.cdc.init(["t"], replace=True)
    assert replication_stop.how_long(src.cdc.settings) == "The schedule was never started."


@live
def test_ending_from_the_home_page_opens_the_question(src, folder):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    s = src.lake.settings
    c = connections.add(s, "Real")
    at = home_page()
    assert f"**{plain('Real')}:** The schedule was never started." in text(at) and button(at, "Start the schedule")
    locked = bool(at.button) and c.needs_password
    click(at, "End the replication")
    if locked:
        at.text_input[0].input(connections_password(s))
        click(at, "Open")
    assert at.title[0].value == "Replication" and src.slots() == 1    # nothing was ended yet
    next(c for c in at.checkbox if c.key == "cdc_end_sure_popup").check().run()
    next(b for b in at.button if b.key == "cdc_end_popup").click()
    at.run()
    assert not at.exception and src.slots() == 0 and "was ended" in at.success[0].value


def connections_password(settings):
    """The password of the test server."""
    from psycopg.conninfo import conninfo_to_dict

    return conninfo_to_dict(settings.dsn).get("password", "")
