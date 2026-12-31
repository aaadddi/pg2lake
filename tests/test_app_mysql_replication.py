"""The Replication page for MySQL, clicked through with Streamlit's AppTest. It is the same page as for Postgres
(test_app_cdc.py). Needs a disposable MySQL, see test_mysql_first_copy.py."""

import shlex
import threading
import time
from contextlib import contextmanager

import pytest

pytest.importorskip("pymysql")
pytest.importorskip("pymysqlreplication")

from test_app_cdc import app, click  # noqa: E402
from test_mysql_collector import until  # noqa: E402
from test_mysql_first_copy import TABLES, copied, database, needs_mysql, rows_of  # noqa: E402

from pg2lake.cdc import CDC, CDCError, iceberg, state  # noqa: E402
from pg2lake.connection.config import make_settings  # noqa: E402
from pg2lake.sources.mysql import hidden  # noqa: E402
from pg2lake.sources.mysql import replication as checks  # noqa: E402
from pg2lake.sources.mysql.source import _parse  # noqa: E402

pytestmark = pytest.mark.filterwarnings("ignore::DeprecationWarning")
MB = 1 << 20


@pytest.fixture
def db(tmp_path):
    """The test database, with its replication as `cdc`."""
    with database("REPEATABLE-READ", tmp_path) as cursor:
        cursor.cdc = CDC(cursor.settings)
        yield cursor
        if state.load(cursor.settings.warehouse):
            from pg2lake.cdc import background

            background.stop(cursor.settings)
            cursor.cdc.drop()


def test_the_command_for_the_same_place(tmp_path):
    """It has the kind, every option, and no password."""
    from pg2lake.ui.views.replication import run_command

    s = make_settings("mysql://me%40x:se%20cret@db.example.com:3307/shop?ssl_mode=required", home=tmp_path / "a b", kind="mysql")
    command = run_command(s)
    assert "cret" not in command and command.endswith(" -W")
    args = shlex.split(command)
    value = {name: args[args.index(name) + 1] for name in ("--url", "--kind", "--schema", "--home")}
    again = make_settings(value["--url"], "se cret", value["--schema"], value["--home"], value["--kind"])
    assert _parse(again.dsn) == _parse(s.dsn) and (again.schema, again.home, again.kind) == (s.schema, s.home, s.kind)


def labels(at):
    """The names of the numbers at the top."""
    return [m.label for m in at.metric]


@needs_mysql
def test_setup_run_and_stop(db, press):
    """From nothing to a replication that works, then its settings, and its end."""
    s = db.settings
    at = click(app(s), "Set up replication")
    assert any("MySQL's log" in c.value for c in at.caption) and set(at.multiselect[0].options) == set(TABLES)
    at.multiselect[0].select("orders").run()
    click(at, "Next"), click(at, "Next"), click(at, "Next")
    limit = next(t for t in at.text_input if t.label == "Disk for saved changes")
    assert limit.value == "2GB" and len(at.selectbox) == 1          # no foreign keys: nothing to copy again by itself
    limit.input("a lot").run()
    assert at.error and next(b for b in at.button if b.label == "Next").disabled
    next(t for t in at.text_input if t.label == "Disk for saved changes").input("40MB").run()
    click(at, "Next"), click(at, "Back")
    assert next(t for t in at.text_input if t.label == "Disk for saved changes").value == "40MB"
    click(at, "Next")
    assert "Nothing is created in MySQL" in at.warning[0].value and state.load(s.warehouse) is None
    next(c for c in at.checkbox if c.label.startswith("Start")).uncheck().run()
    click(at, "Take the first snapshot")
    p = state.load(s.warehouse)
    assert not at.error and (p.tables, p.log_limit) == (["orders"], 40 * MB)
    assert labels(at) == ["Schedule", "Last checked", "Last snapshot", "Waiting in the log"]      # as for Postgres

    db.execute("INSERT INTO orders VALUES (7, 7)")
    click(at, "Show the changes waiting")
    assert list(at.dataframe[-1].value["change"]) == ["Inserted"] and list(at.dataframe[-1].value["row"]) == ["7"]
    db.cdc.run_once()
    assert copied(s, "orders") == rows_of(db, "orders")
    positions = next(d.value for d in at.run().dataframe if "value" in d.value)
    assert "of the 40.0 MB it may take" in positions.set_index("").loc["Saved on this computer", "value"]

    for wrong in ("much", ""):
        next(t for t in at.text_input if t.label == "Disk for saved changes").input(wrong)
        click(at, "Save")
        assert "isn't a size" in at.error[0].value and state.load(s.warehouse).log_limit == 40 * MB
    next(t for t in at.text_input if t.label == "Disk for saved changes").input("50MB")
    click(at, "Save")
    assert state.load(s.warehouse).log_limit == 50 * MB
    click(at, "Save")
    assert state.load(s.warehouse).log_limit == 50 * MB

    click(at, "All replications")
    assert "Changes saved here" in labels(at)
    press(at)
    next(c for c in at.checkbox if c.label.startswith("I understand that starting")).check().run()
    click(at, "Stop replicating")
    assert state.load(s.warehouse) is None and any(b.label == "Set up replication" for b in at.button)


@needs_mysql
def test_a_limit_that_is_nearly_used_up(db):
    """The page says so while the log is only being saved, and the numbers stay the same four."""
    s = db.settings
    db.execute("CREATE TABLE big (id INT PRIMARY KEY, t LONGTEXT)")
    db.cdc.init(["big"], log_limit=2 * MB, every_s=600)
    at = app(s)
    at.session_state["page_view"] = "main"
    saving = threading.Thread(target=db.cdc.start)
    saving.start()
    try:
        until(lambda: (state.load(s.warehouse).last_run or {}).get("at"))
        db.execute("INSERT INTO big VALUES (1, REPEAT('x', 1300000))")
        until(lambda: CDC(s).status()["saved_bytes"] > 1_300_000)
        until(lambda: any("More than 50%" in w.value for w in at.run().warning))
        assert labels(at) == ["Schedule", "Last checked", "Last snapshot", "Waiting in the log"]
    finally:
        db.cdc.stop(), saving.join()


@needs_mysql
@pytest.mark.parametrize("what", ["deleted log", "new column"])
def test_copying_again_after_a_confirmation(db, what):
    """Nothing is read before the user agrees. Then the copy is right, and the schedule runs."""
    s = db.settings
    db.cdc.init(["orders"], log_limit=30 * MB, copy_again_s=900)
    if what == "deleted log":
        db.execute("INSERT INTO orders VALUES (1, 1)")
        db.execute("FLUSH BINARY LOGS")
        time.sleep(1.1)
        db.execute("PURGE BINARY LOGS BEFORE NOW()")
    else:
        db.execute("ALTER TABLE orders ADD extra INT")
    db.execute("DELETE FROM orders WHERE id = -5")
    with pytest.raises(CDCError):
        db.cdc.run_once()
    position = state.load(s.warehouse).position
    at = app(s)
    at.session_state["page_view"] = "main"
    at.run()
    assert "can't go on" in at.error[0].value and ("deleted" if what == "deleted log" else "added extra") in at.error[0].value
    assert "cdc drop" not in " ".join(e.value for e in at.error)               # commands are for the command line
    click(at, "Copy the tables again…")
    assert any("table" in d.value and list(d.value["table"]) == ["orders"] for d in at.dataframe)
    assert next(b for b in at.button if b.label == "Copy now").disabled and state.load(s.warehouse).position == position
    click(at, "Not now")
    click(at, "Copy the tables again…")
    next(c for c in at.checkbox if "loads the database" in c.label).check().run()
    click(at, "Copy now")
    assert not at.error and at.metric[0].value == "Running" and "copied again" in at.success[0].value
    p = state.load(s.warehouse)
    assert (p.log_limit, p.copy_again_s) == (30 * MB, 900) and p.position > position
    assert copied(s, "orders") == rows_of(db, "orders")


@needs_mysql
def test_the_schedule_goes_on_if_a_copy_cannot_begin(db):
    """Nothing was changed, so what ran before runs again. After a copy that failed halfway it stays stopped."""
    from pg2lake.cdc import background

    s = db.settings
    db.cdc.init(["orders"])

    def copy_now():
        """Click through the closed section."""
        at = app(s)
        at.session_state["page_view"] = "main"
        click(at.run(), "Copy the tables again…")
        next(c for c in at.checkbox if "loads the database" in c.label).check().run()
        return click(at, "Copy now")

    background.start(s)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(CDC, "check_newest", lambda *_: (_ for _ in ()).throw(CDCError("can't begin")))
        at = copy_now()
    assert "can't begin" in at.error[0].value and state.runner_active(s.warehouse) and state.load(s.warehouse).last_error is None
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(iceberg, "write_snapshots", lambda *_: (_ for _ in ()).throw(RuntimeError("disk full")))
        at = copy_now()
    assert any("disk full" in e.value for e in at.error) and not state.runner_active(s.warehouse)


@needs_mysql
@pytest.mark.parametrize("stopped_before", [False, True])
def test_a_schedule_that_is_busy(db, monkeypatch, stopped_before):
    """It can't be stopped in time, so nothing is copied and it goes on, unless the user had asked it to stop before."""
    from pg2lake.cdc import background
    from pg2lake.ui.views.replication_copy_again import _copy

    s = db.settings
    db.cdc.init(["orders"], every_s=1)
    before = state.load(s.warehouse).created_at
    capturing, going_on, really = threading.Event(), threading.Event(), CDC.run_once
    monkeypatch.setattr(CDC, "run_once", lambda self: (capturing.set(), going_on.wait(60), really(self))[2])
    monkeypatch.setattr(background, "stop", lambda settings, stop=background.stop: stop(settings, 1))
    busy = threading.Thread(target=db.cdc.start)
    busy.start()
    try:
        assert capturing.wait(30)
        if stopped_before:
            state.request_stop(s.warehouse)
        with pytest.raises(ValueError, match="still busy"):
            _copy(s)
        assert state.stop_requested(s.warehouse) == stopped_before and state.load(s.warehouse).created_at == before
        going_on.set()
        if stopped_before:
            busy.join(20)
            assert not busy.is_alive()
        else:
            until(lambda: state.load(s.warehouse).last_run)
            assert busy.is_alive()
    finally:
        going_on.set(), db.cdc.stop(), busy.join(30)


@needs_mysql
@pytest.mark.parametrize("withdrawn", [True, False])
def test_a_schedule_that_ends_slowly(db, monkeypatch, withdrawn):
    """It has seen the request, and saving the log takes long to end. If the request is withdrawn meanwhile, it goes on."""
    from pg2lake.cdc import background

    s = db.settings
    db.cdc.init(["orders"], every_s=1)
    ending, may_end, saving = threading.Event(), threading.Event(), CDC._saving

    @contextmanager
    def slowly(self, on_run):
        """_saving, whose end takes until `may_end`."""
        with saving(self, on_run) as found:
            yield found
            ending.set()
            may_end.wait(60)

    monkeypatch.setattr(CDC, "_saving", slowly)
    schedule = threading.Thread(target=db.cdc.start)
    schedule.start()
    try:
        until(lambda: state.load(s.warehouse).last_run)
        assert not background.stop(s, 1) and ending.wait(30)
        if withdrawn:
            background.withdraw_stop(s)                          # returns although it is still ending
        before = state.load(s.warehouse).last_run["at"]
        db.execute("INSERT INTO orders VALUES (77, 7)")
        may_end.set()
        if withdrawn:
            until(lambda: state.load(s.warehouse).last_run["at"] > before and copied(s, "orders") == rows_of(db, "orders"))
            assert schedule.is_alive() and state.runner_active(s.warehouse)
        else:
            schedule.join(20)
            assert not schedule.is_alive() and not state.interrupted(s.warehouse)
    finally:
        may_end.set(), db.cdc.stop(), schedule.join(30)


@needs_mysql
def test_a_stop_that_is_withdrawn_too_late(db, monkeypatch):
    """The run has decided to end, and only takes long to do it. So it is started again, as a process of its own."""
    from pg2lake.cdc import background

    s = db.settings
    db.cdc.init(["orders"], every_s=1)
    decided, may_end, ends = threading.Event(), threading.Event(), CDC._ends
    monkeypatch.setattr(CDC, "_ends", lambda self: (ends(self), decided.set(), may_end.wait(60))[0])
    schedule = threading.Thread(target=db.cdc.start)
    schedule.start()
    try:
        until(lambda: state.load(s.warehouse).last_run)
        assert not background.stop(s, 1) and decided.wait(30)
        withdrawing = threading.Thread(target=background.withdraw_stop, args=(s,))
        withdrawing.start()
        time.sleep(4)
        assert withdrawing.is_alive()                                    # it waits for the end, however long that takes
        db.execute("INSERT INTO orders VALUES (78, 7)")
        may_end.set()
        schedule.join(20), withdrawing.join(40)
        assert not schedule.is_alive() and not withdrawing.is_alive() and state.runner_active(s.warehouse)
        until(lambda: copied(s, "orders") == rows_of(db, "orders"))
    finally:
        may_end.set(), db.cdc.stop(), schedule.join(30)
        assert background.stop(s, 30)


@needs_mysql
@pytest.mark.parametrize("withdrawn", [True, False])
def test_a_schedule_that_only_saves_the_log(db, monkeypatch, withdrawn):
    """Applying failed, so it only saves the log until it is stopped, and then raises the error. If the stop is withdrawn while it is
    ending, it goes on, and tries to apply again."""
    from pg2lake.cdc import background

    s = db.settings
    db.cdc.init(["orders"], every_s=1)
    failing, ending, may_end, saving, really = [True], threading.Event(), threading.Event(), CDC._saving, CDC.run_once
    errors, failed = [], threading.Event()

    def run_once(self):
        """Fails while `failing`."""
        if failing[0]:
            failed.set()
            raise ValueError("can't apply this")
        return really(self)

    @contextmanager
    def slowly(self, on_run):
        """_saving, whose end takes until `may_end`, also after an error."""
        with saving(self, on_run) as found:
            try:
                yield found
            finally:
                ending.set()
                may_end.wait(60)

    def run():
        """start(), keeping its error."""
        try:
            db.cdc.start()
        except ValueError as e:
            errors.append(str(e))

    monkeypatch.setattr(CDC, "run_once", run_once)
    monkeypatch.setattr(CDC, "_saving", slowly)
    schedule = threading.Thread(target=run)
    schedule.start()
    try:
        assert failed.wait(30) and not background.stop(s, 2) and ending.wait(30)
        db.execute("INSERT INTO orders VALUES (79, 7)")
        failing[0] = False
        if withdrawn:
            background.withdraw_stop(s)
        may_end.set()
        if withdrawn:
            until(lambda: copied(s, "orders") == rows_of(db, "orders"))
            assert schedule.is_alive() and not errors
        else:
            schedule.join(20)
            assert errors == ["can't apply this"] and not state.interrupted(s.warehouse)
    finally:
        may_end.set(), db.cdc.stop(), schedule.join(30)


@needs_mysql
def test_a_new_copy_that_was_killed(db, monkeypatch):
    """The page offers to copy again with the same settings, not a new setup. While it is being copied, it says so."""
    s = db.settings
    db.cdc.init(["orders"], log_limit=30 * MB)
    with monkeypatch.context() as patch, pytest.raises(RuntimeError):
        patch.setattr(iceberg, "write_snapshots", lambda *_: (_ for _ in ()).throw(RuntimeError("killed")))
        patch.setattr(db.cdc, "_undone", lambda *_: False)
        db.cdc.start_over()
    at = app(s)
    at.session_state["page_view"] = "main"
    with state.lock(s.warehouse):
        assert "being copied again" in at.run().info[0].value and not at.error
    at.run()
    assert "can't go on" in at.error[0].value and not any(b.label == "Set it up again" for b in at.button)
    click(at, "Copy the tables again…")
    next(c for c in at.checkbox if "loads the database" in c.label).check().run()
    click(at, "Copy now")
    assert not at.error and at.metric[0].value == "Running" and state.load(s.warehouse).log_limit == 30 * MB
    assert copied(s, "orders") == rows_of(db, "orders")


@needs_mysql
def test_how_often_to_look_for_hidden_changes(db, monkeypatch):
    """The setting is on the page, and a warning about statistics that can't be used is shown there."""
    db.cdc.init(["orders"], watch_sessions_s=10)
    at = app(db.settings)
    at.session_state["page_view"] = "main"
    at.run()
    chosen = next(s for s in at.selectbox if s.label == "Look for sessions without logging every")
    assert chosen.value == 10
    chosen.select(300.0)
    click(at, "Save")
    assert state.load(db.settings.warehouse).watch_sessions_s == 300
    monkeypatch.setattr(hidden, "_gap", lambda conn: "they are turned off")       # really: test_mysql_hidden.py
    db.cdc.run_once()
    at.run()
    assert any("may go unnoticed" in w.value for w in at.warning)


@needs_mysql
def test_a_page_that_is_older_than_the_saved_plan(db, monkeypatch):
    """pg2lake was updated while the page is open: it still shows the replication, and says what to do when something is changed. The schedule
    of the newer version isn't stopped for a change that is then refused."""
    db.cdc.init(["orders"])
    with state._connect(db.settings.warehouse) as con:
        con.execute("UPDATE cdc SET body = json_set(body, '$.of_a_newer_version', 1)")
    at = app(db.settings)
    at.session_state["page_view"] = "main"
    at.run()
    assert not at.exception and not at.error and "Saving changes" in str([t.value for t in at.dataframe])
    click(at, "Save")
    assert not at.exception and any("newer version of pg2lake" in e.value for e in at.error)
    from pg2lake.cdc import background
    from pg2lake.ui.views.replication_copy_again import _copy

    stopped = []
    with monkeypatch.context() as running:
        running.setattr(state, "runner_active", lambda warehouse: True)
        running.setattr(background, "stop", lambda settings: stopped.append(settings) or True)
        next(c for c in at.checkbox if c.label.startswith("I understand that starting")).check().run()
        click(at, "Stop replicating")
        assert any("newer version of pg2lake" in e.value for e in at.error)
        with pytest.raises(state.Newer):
            _copy(db.settings)
    assert not stopped
    with state._connect(db.settings.warehouse) as con:                    # so that the test can clean up
        con.execute("UPDATE cdc SET body = json_remove(body, '$.of_a_newer_version')")


@needs_mysql
def test_tables_that_foreign_keys_change(db):
    """Setup asks how often to copy them again, if this server doesn't log such changes. The page lists those that wait for it."""
    s = db.settings
    db.execute("CREATE TABLE parts (id INT PRIMARY KEY, o INT, FOREIGN KEY (o) REFERENCES orders (id) ON DELETE CASCADE)")
    db.execute("INSERT INTO parts VALUES (1, -1), (2, -2), (3, -3)")
    logged = checks.logs_cascades(db.connection)
    assert db.cdc.changed_unlogged(["orders", "parts"]) != logged and not db.cdc.changed_unlogged(["orders", "items"])
    at = app(s)
    at.session_state["cdc_plan"] = {"tables": ["parts", "orders"]}
    at.session_state["cdc_step"] = 3
    at.run()
    assert [x.label for x in at.selectbox] == ["Take a snapshot", *([] if logged else ["Copy a table again at most every"])]
    if logged:
        return
    at.selectbox[1].select("6h").run()
    click(at, "Next")
    next(c for c in at.checkbox if c.label.startswith("Start")).uncheck().run()
    click(at, "Take the first snapshot")
    assert state.load(s.warehouse).copy_again_s == 6 * 3600
    for n in (1, 2):                                             # the second time it has to wait
        db.execute(f"DELETE FROM orders WHERE id = -{n}")
        db.cdc.run_once()
    at.run()
    waiting = next(d.value for d in at.dataframe if "copied again" in d.value)
    assert list(waiting["table"]) == ["parts"] and waiting["copied again"][0].startswith("after ") and "orders" in waiting["why"][0]
    assert "Copy a table again at most every" in [x.label for x in at.selectbox]


@needs_mysql
def test_the_whole_app_opens_it(db):
    """From the menu, and the pages that aren't ready say so."""
    from pathlib import Path

    from streamlit.testing.v1 import AppTest

    import pg2lake

    db.cdc.init(["orders"])
    at = AppTest.from_file(str(Path(pg2lake.__file__).parent / "ui" / "app.py"), default_timeout=60)
    at.session_state["settings"] = db.settings
    at.run()
    assert not at.exception
    next(b for b in at.button if b.key == "open_Replication").click()
    at.run()
    assert not at.exception and "Changes saved here" in labels(at)
