"""A plan or status that a newer version of pg2lake saved, such as after an update while an old page is still open: it can be shown, but
nothing may be changed, because this version doesn't know all of it."""

import json

import pytest

from pg2lake.cdc import CDC, state
from pg2lake.connection.config import make_settings
from pg2lake.sources.mysql import collector


@pytest.fixture
def newer(tmp_path):
    """Settings of a replication with a field that this version doesn't know."""
    settings = make_settings("postgresql://me@localhost:1/x", home=tmp_path)
    state.save(settings.warehouse, state.Pipeline({"t": []}, {}, {}, state="replicating", position=7))
    with state._connect(settings.warehouse) as con:
        body = json.loads(con.execute("SELECT body FROM cdc").fetchone()[0]) | {"of_a_newer_version": [1]}
        con.execute("UPDATE cdc SET body = ?", (json.dumps(body),))
    return settings


def body(settings):
    """What is saved, as text."""
    with state._connect(settings.warehouse) as con:
        return con.execute("SELECT body FROM cdc").fetchone()[0]


def test_it_can_be_read_but_not_changed(newer):
    """Not by a run, a new setting, a snapshot, the schedule or its removal. Nothing is asked of the source, and nothing is lost."""
    before, p, cdc = body(newer), state.load(newer.warehouse), CDC(newer)
    assert p.tables == ["t"] and p.position == 7 and p.unknown == ("of_a_newer_version",)
    for change in (cdc.run_once, lambda: cdc.configure(every_s=5), cdc.start, cdc.drop, lambda: state.save(newer.warehouse, p)):
        with pytest.raises(state.Newer, match="newer version of pg2lake.*restart this process or page.*of_a_newer_version"):
            change()
    assert body(newer) == before and not state.runner_active(newer.warehouse) and not state.locked(newer.warehouse)


def test_an_interrupted_one_stays_interrupted(newer):
    """The home page finds it by the notes of its last run, so this version may not clear them when it refuses to go on."""
    state.mark_running(newer.warehouse)
    assert state.interrupted(newer.warehouse)
    with pytest.raises(state.Newer):
        CDC(newer).start()
    assert state.interrupted(newer.warehouse)


def test_it_never_looks_started(newer, monkeypatch):
    """background.start waits for the lock of a running schedule, so one that is refused may not take it, not even for a moment."""
    taken, runner = [], state.runner
    monkeypatch.setattr(state, "runner", lambda warehouse: taken.append(warehouse) or runner(warehouse))
    with pytest.raises(state.Newer):
        CDC(newer).start()
    assert not taken


def test_a_plan_of_this_version(newer):
    """Has nothing unknown, and nothing about that is saved."""
    state.delete(newer.warehouse)
    state.save(newer.warehouse, state.Pipeline({}, {}, {}))
    assert state.load(newer.warehouse).unknown == () and "unknown" not in body(newer)


def test_the_status_of_a_newer_collector(tmp_path):
    """It is only for showing, so what isn't known is left out."""
    collector.folder(tmp_path).mkdir()
    saved = {"state": "collecting", "since": 1, "updated": 2, "position": 3, "limit": 4, "of_a_newer_version": 5}
    (collector.folder(tmp_path) / collector.STATUS_FILE).write_text(json.dumps(saved))
    assert collector.status(tmp_path) == collector.Status("collecting", 1, 2, 3, 4)
