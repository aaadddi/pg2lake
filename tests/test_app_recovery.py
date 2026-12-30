"""The home page's list of interrupted replications: what is listed, passwords, and what is said afterwards."""

import time
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

import pg2lake
from pg2lake.cdc import recovery, replications, state
from pg2lake.cdc.recovery import FAILED, LOST, RUNNING, Outcome
from pg2lake.connection import config, connections, workspaces
from pg2lake.connection.config import make_settings

PW = "s3cret pw"


@pytest.fixture(autouse=True)
def folder(tmp_path, monkeypatch):
    """An empty start folder, and no database configured."""
    monkeypatch.setattr(config, "_START_DIR", tmp_path)
    monkeypatch.setattr("pg2lake.ui.views.home._start", lambda: None)
    return tmp_path


@pytest.fixture
def started(monkeypatch):
    """Databases that let `PW` in, and a recover() that only notes what it was asked for: {database: outcome} can be set."""
    calls, outcomes = [], {}

    def recover(settings):
        """Note it, and end the interruption as the real one does if it works."""
        name = settings.dsn.split("dbname=")[-1].split()[0] if "dbname=" in settings.dsn else settings.schema
        calls.append((name, workspaces.name_of(settings), PW.replace(" ", "\\ ") in settings.dsn or PW in settings.dsn))
        outcome = outcomes.get(name, Outcome(RUNNING))
        if outcome.state == RUNNING:
            state.clear_running(settings.warehouse)
        return outcome

    monkeypatch.setattr("pg2lake.ui.views.recovery.recover", recover)
    monkeypatch.setattr("pg2lake.ui.views.home._probe", lambda s: (True, "3 tables") if "wrong" not in s.dsn else (False, "wrong password"))
    recover.calls, recover.outcomes = calls, outcomes
    return recover


def interrupted(name, password=None, kind="postgres", replication=workspaces.MAIN):
    """A saved connection with a replication that ended with the computer."""
    url = f"postgresql://me@localhost:1/{name}" if kind == "postgres" else f"mysql://me@localhost:1/{name}"
    s = make_settings(url, password, None if kind == "postgres" else name, kind=kind)
    c = connections.add(s, name.title())
    at = workspaces.workspace(c.settings(), replication).warehouse
    state.save(at, state.Pipeline(columns={"a": [], "b": []}, types={}, keys={}, state="replicating", last_run={"at": time.time() - 7200, "tables": {}}))
    state.mark_running(at)
    return c, at


def app():
    """The home page."""
    at = AppTest.from_file(str(Path(pg2lake.__file__).parent / "ui" / "app.py"), default_timeout=60).run()
    assert not at.exception, at.exception
    return at


def click(at, key_or_label):
    """Press a button."""
    next(b for b in at.button if key_or_label in (b.key, b.label)).click()
    at.run()
    assert not at.exception, at.exception
    return at


def headings(at):
    """The texts of the subheaders."""
    return [s.value for s in at.subheader]


def test_only_what_nobody_stopped_is_listed():
    c, warehouse = interrupted("shop")
    listed = lambda: [r.name for r in recovery.interrupted(c.settings())]  # noqa: E731
    assert listed() == ["main"]
    state.request_stop(warehouse)                                     # stopped, but its process died before it could end
    assert listed() == []
    state.clear_stop_request(warehouse)
    with state.runner(warehouse):
        assert listed() == []                                         # running
    assert listed() == ["main"]
    state.delete(warehouse)
    assert listed() == [] and not state.interrupted(warehouse)        # nothing is left for one that is set up later


def test_no_password_needed(started):
    interrupted("shop"), interrupted("billing", replication="backup")
    at = app()
    assert headings(at)[0] == "2 replications were interrupted"
    rows = at.dataframe[0].value
    assert rows["name"].tolist() == ["Shop", "Billing · backup"] and rows["tables"].tolist() == [2, 2]
    assert rows["password"].tolist() == ["Not needed"] * 2 and rows["last update"][0] == "2 h ago"
    click(at, "Recover selected")
    assert sorted(started.calls) == [("billing", "backup", False), ("shop", "main", False)]
    assert at.success[0].value == "Running again: Shop, Billing · backup" and "interrupted" not in str(headings(at))
    click(at, "Close")
    assert not at.success


def test_passwords_are_asked_for_together(started):
    interrupted("shop", PW), interrupted("billing", PW), interrupted("open")
    interrupted("shop", PW, replication="backup")                     # one database, asked for once
    at = app()
    assert sorted(at.dataframe[0].value["password"]) == ["Not needed", "Required", "Required", "Required"]
    click(at, "Recover selected")
    assert not started.calls and sorted(t.label for t in at.text_input) == ["Billing (Postgres)", "Shop (Postgres)"]
    assert any("the one for 2 databases" in m.value for m in at.markdown)
    next(t for t in at.text_input if "Shop" in t.label).input(PW)
    next(t for t in at.text_input if "Billing" in t.label).input("wrong")
    click(at, "Recover")
    assert sorted(started.calls) == [("open", "main", False), ("shop", "backup", True), ("shop", "main", True)]
    assert [t.label for t in at.text_input] == ["Billing (Postgres)"] and "wrong password" in [e.value for e in at.error]
    next(iter(at.text_input)).input(PW)
    click(at, "Recover")
    assert started.calls[-1] == ("billing", "main", True) and not at.text_input and not at.error
    assert "Billing" in at.success[0].value and "Shop" in at.success[0].value
    assert PW not in connections._path().read_text()


def test_an_empty_password_starts_nothing(started):
    interrupted("shop", PW)
    at = click(click(app(), "Recover selected"), "Recover")
    assert not started.calls and "Enter the password" in [e.value for e in at.error]


def test_not_now_hides_it_until_pg2lake_is_opened_again(started):
    c, warehouse = interrupted("shop")
    at = click(app(), "Not now")
    assert "interrupted" not in str(headings(at)) and not started.calls and state.interrupted(warehouse)
    interrupted("billing")                                            # another one, later
    assert headings(at.run())[0] == "1 replication was interrupted"
    assert headings(app())[0] == "2 replications were interrupted"


def test_an_archived_connection_is_listed_too(started):
    c, _ = interrupted("shop")
    connections.set_archived(c.id, True)
    at = app()
    assert headings(at)[0] == "1 replication was interrupted" and "No connections yet" in headings(at)
    click(at, "Recover selected")
    assert started.calls == [("shop", "main", False)]


@pytest.mark.parametrize("kind, how", [("postgres", "Stop replicating"), ("mysql", "pg2lake cdc drop")])
def test_lost_changes_and_how_to_start_over(started, kind, how):
    interrupted("shop", kind=kind)
    started.outcomes["shop"] = Outcome(LOST, "The log is gone.")
    at = click(app(), "Recover selected")
    assert "can't go on. The log is gone." in at.error[0].value and any(how in c.value for c in at.caption)
    assert headings(at)[0] == "1 replication was interrupted"         # still there, for another day


def test_failures_and_s3(started):
    interrupted("shop"), interrupted("billing")
    started.outcomes |= {"shop": Outcome(FAILED, "no free slot"), "billing": Outcome(RUNNING, s3="S3: the login has expired.")}
    at = click(app(), "Recover selected")
    assert "Shop didn't start: no free slot" in at.error[0].value
    assert "Billing is running, but S3 can't be used: S3: the login has expired." in at.warning[0].value
    assert "Running again: Billing" in at.success[0].value and any("S3 login" in m.value for m in at.markdown)


def test_the_list_says_interrupted(monkeypatch):
    c, warehouse = interrupted("shop")
    p = state.load(warehouse)
    p.last_error = {"at": time.time(), "message": "the database shut down first"}
    state.save(warehouse, p)
    found, problem = replications.listing(c.settings())
    assert problem and [r.status for r in found] == [replications.INTERRUPTED]


def test_the_list_without_the_mysql_packages(monkeypatch):
    """It still shows the replications, and says what to install."""
    from pg2lake.sources import logs

    def missing(settings):
        """They aren't installed."""
        raise ImportError("pip install 'pg2lake[mysql]'")

    c, _ = interrupted("shop", kind="mysql")
    monkeypatch.setattr(logs, "of", missing)
    found, problem = replications.listing(c.settings())
    assert [r.name for r in found] == ["main"] and "pg2lake[mysql]" in problem


def test_an_error_that_has_nothing_to_do_with_a_database(monkeypatch):
    """`config --init` needs no database, so its own error is the one to see."""
    from pg2lake.cli.main import main
    from pg2lake.connection import config_file

    def refused(folder):
        """The folder can't be written to."""
        raise PermissionError("not allowed here")

    monkeypatch.setattr(config_file, "create", refused)
    with pytest.raises(PermissionError, match="not allowed here"):
        main(["config", "--init"])
