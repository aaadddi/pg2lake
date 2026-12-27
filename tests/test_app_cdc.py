"""The CDC parts of the interface, clicked through with Streamlit's AppTest against a real Postgres
(see test_cdc_postgres.py for the container)."""

import shlex
import threading
import time

import pytest
from psycopg.conninfo import conninfo_to_dict
from test_cdc_postgres import FILL, SIMPLE, URL, src  # noqa: F401  (src is a fixture)

from pg2lake.cdc import CDCError, state
from pg2lake.connection.config import make_settings
from pg2lake.copies import disk_use, lakehouse
from pg2lake.ui.views.replication_setup import DEFAULTS

live = pytest.mark.skipif(not URL, reason="set PG2LAKE_TEST_CDC_PG to a disposable Postgres with wal_level=logical")


def test_run_command_has_no_password_and_connects_to_the_same_place(tmp_path):
    from pg2lake.ui.views.replication import run_command

    s = make_settings("postgresql://me%40x:se%20cret@db.example.com:5433/my%20db?sslmode=require", schema="Odd one",
                      home=tmp_path / "a b")
    cmd = run_command(s)
    assert "cret" not in cmd and cmd.endswith(" -W")
    args = shlex.split(cmd)
    again = make_settings(args[args.index("--url") + 1], "se cret", args[args.index("--schema") + 1],
                          args[args.index("--home") + 1])
    assert conninfo_to_dict(again.dsn) == conninfo_to_dict(s.dsn)
    assert (again.schema, again.home) == (s.schema, s.home)


def app(settings):
    from streamlit.testing.v1 import AppTest

    script = """
import streamlit as st
from pg2lake import sources
from pg2lake.ui.views import replication
s = st.session_state.settings_
replication.render(s, sources.list_tables(s))
"""
    at = AppTest.from_string(script, default_timeout=60)
    at.session_state["settings_"] = settings
    at.run()
    assert not at.exception
    return at


def click(at, label):
    next(b for b in at.button if b.label == label).click()
    at.run()
    assert not at.exception, at.exception
    return at


@live
def test_setup_run_and_stop(src):  # noqa: F811
    src.sql(SIMPLE, FILL, "CREATE TABLE odd (i interval)")
    s = src.lake.settings
    at = click(app(s), "Set up replication")
    assert at.multiselect[0].options == ["t"]                     # odd is listed with its reason instead
    assert "interval" in at.dataframe[0].value.iloc[0, 1]
    assert next(b for b in at.button if b.label == "Next").disabled
    at.multiselect[0].select("t").run()
    click(at, "Next"), click(at, "Next"), click(at, "Next")
    at.selectbox[0].select("5m").run()
    at.text_input[0].input("soon").run()
    assert at.error and next(b for b in at.button if b.label == "Next").disabled
    at.text_input[0].input("2h").run()
    click(at, "Next"), click(at, "Back")
    assert (at.selectbox[0].value, at.text_input[0].value) == ("5m", "2h")      # kept while going back
    assert src.slots() == 0                                        # nothing created before the last step
    click(at, "Next")
    at.checkbox[0].uncheck().run()                                 # don't start the schedule
    click(at, "Take the first snapshot")
    assert not at.error and at.metric[0].value == "Not running"     # the setup made way for the status
    p = state.load(s.warehouse)
    assert (p.tables, p.every_s, p.retention_s) == (["t"], 300, 7200)

    before = lakehouse.versions(s)
    src.sql("UPDATE t SET v = 'x' WHERE id < 4")
    click(at, "Show the changes waiting")
    assert list(at.dataframe[-1].value["change"]) == ["Updated"] * 3
    src.cdc.run_once()
    assert lakehouse.versions(s) != before                         # what makes the other pages reload
    src.same("t")
    row = next(r for r in disk_use.report(s, "t") if r["format"] == "iceberg")
    assert row["rows"] == 5000 and row["smaller_than_postgres"] and "CDC" in row["options"]

    assert next(b for b in at.button if b.label == "Stop replicating").disabled
    at.checkbox[0].check().run()
    click(at, "Stop replicating")
    row = next(r for r in disk_use.report(s, "t") if r["format"] == "iceberg")
    assert "no longer updated" in row["options"]                   # still listed
    assert src.slots() == 0 and any(b.label == "Set up replication" for b in at.button)


@live
def test_tables_without_a_key_can_be_chosen(src):  # noqa: F811
    src.sql("CREATE TABLE keyless (a int, v text)", "INSERT INTO keyless VALUES (1, 'x'), (1, 'x')",
            "CREATE TABLE odd (id int PRIMARY KEY, i interval)")
    at = click(app(src.lake.settings), "Set up replication")
    assert at.success and at.multiselect[0].options == ["keyless"]
    at.multiselect[0].select("keyless").run()
    assert any("No primary key needed for keyless" in c.value for c in at.caption)
    for _ in range(4):
        click(at, "Next")
    assert "REPLICA IDENTITY FULL" in at.info[0].value and src.identity("keyless") == "d"     # nothing changed yet
    next(c for c in at.checkbox if c.label.startswith("Start")).uncheck().run()
    click(at, "Take the first snapshot")
    src.sql("UPDATE keyless SET v = 'y' WHERE a = 1")
    click(at, "Show the changes waiting")
    assert list(at.dataframe[-1].value["row"]) == ["1, y"] * 2
    src.check("keyless")


@live
def test_a_setup_opened_before_an_update_still_works(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    for missing in ("folder", "every", "retention", "size", "start"):
        at = app(src.lake.settings)
        at.session_state["cdc_plan"] = {k: v for k, v in {**DEFAULTS, "tables": ["t"]}.items() if k != missing}
        for step in (2, 3, 4):
            at.session_state["cdc_step"] = step
            at.run()
            assert not at.exception, (missing, step)


@live
def test_nothing_to_choose_is_explained(src):  # noqa: F811
    src.sql("CREATE TABLE odd (id int PRIMARY KEY, i interval)")
    at = click(app(src.lake.settings), "Set up replication")
    assert not at.success and not at.multiselect and "Found 1 table, but none" in at.info[0].value
    assert "interval" in at.dataframe[0].value["why"][0]


@live
def test_status_shows_a_running_loop_and_the_last_failure(src, press):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], every_s=.2)
    s = src.lake.settings
    at = app(s)
    assert list(at.dataframe[0].value["status"]) == ["Not running"]
    press(at)
    assert at.metric[0].value == "Not running"
    loop = threading.Thread(target=src.cdc.start)
    loop.start()
    try:
        deadline = time.time() + 10
        while not state.runner_active(s.warehouse) and time.time() < deadline:
            time.sleep(.05)
        assert list(app(s).dataframe[0].value["status"]) == ["✓ running"]
        assert at.run().metric[0].value == "Running"
        with pytest.raises(ValueError, match="already running"):
            src.lake.cdc().start()
    finally:
        src.cdc.stop()
        loop.join()
    assert not state.runner_active(s.warehouse)
    src.sql("ALTER TABLE t ADD COLUMN extra int")
    with pytest.raises(CDCError):
        src.cdc.run_once()
    assert list(app(s).dataframe[0].value["status"]) == ["✗ last run failed"]
    at.run()
    assert "added extra" in at.error[0].value and at.metric[0].value == "Not running"


@live
def test_existing_tables_need_the_box_ticked(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.lake.convert("t")
    src.lake.register("t", "iceberg")
    at = click(app(src.lake.settings), "Set up replication")
    at.multiselect[0].select("t").run()
    for _ in range(4):
        click(at, "Next")
    assert next(b for b in at.button if b.label == "Take the first snapshot").disabled
    next(c for c in at.checkbox if c.label.startswith("Replace")).check().run()
    next(c for c in at.checkbox if c.label.startswith("Start")).uncheck().run()
    click(at, "Take the first snapshot")
    assert not at.error and state.load(src.lake.settings.warehouse).tables == ["t"]


@live
def test_the_whole_app_follows_changes_without_a_reload(src):  # noqa: F811
    from pathlib import Path

    from streamlit.testing.v1 import AppTest

    import pg2lake

    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    at = AppTest.from_file(str(Path(pg2lake.__file__).parent / "ui" / "app.py"), default_timeout=60)
    at.session_state["settings"] = src.lake.settings

    def count():
        """Rows of t as (Postgres, each copy), from the Query page."""
        next(b for b in at.button if b.label.startswith("Run on Postgres")).click()
        at.run()
        assert not at.exception
        return [r.result.rows for r in at.session_state["multi"]["results"]]

    at.run()
    assert not at.exception and [m.value for m in at.metric] == ["1", "1", "1"]     # in Postgres, copied, replicated
    next(b for b in at.button if b.key == "open_Query").click()
    at.run()
    at.text_area[0].input("SELECT COUNT(*) AS n FROM t").run()
    assert count() == [[(5000,)]] * 3                  # Postgres, DuckDB, ClickHouse
    src.sql("DELETE FROM t WHERE id <= 10")
    src.cdc.run_once()
    assert count() == [[(4990,)]] * 3
    src.cdc.drop()
    assert count() == [[(4990,)]] * 3                  # the copy stays usable
