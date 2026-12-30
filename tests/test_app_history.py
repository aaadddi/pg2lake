"""The Snapshots and Changes pages, and what other databases get instead, clicked through with AppTest."""

import sqlite3
import time
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest
from test_app_cdc import click, live
from test_cdc_postgres import FILL, SIMPLE, src  # noqa: F401  (src is a fixture)

import pg2lake
from pg2lake.cdc import change_log, history
from pg2lake.connection.config import make_settings


def open_page(settings, path):
    """The real app with this connection open, on one page."""
    at = AppTest.from_file(str(Path(pg2lake.__file__).parent / "ui" / "app.py"), default_timeout=60)
    at.session_state["settings"] = settings
    at.run()
    go_to(at, path)
    return at


def go_to(at, path):
    """Open another page of the same session."""
    at._page_hash = next(h for h, p in at._registered_pages.items() if p["url_pathname"] == path)
    at.run()
    assert not at.exception, at.exception


def text_of(at):
    """All plain text of the page."""
    return "\n".join(str(e.value) for kind in (at.title, at.subheader, at.markdown, at.caption, at.info) for e in kind)


def metrics(at):
    """The figures at the top of the page."""
    return {m.label: m.value for m in at.metric}


def listed(at, *columns):
    """These columns of the first table on the page, as one list per row."""
    return at.dataframe[0].value[list(columns)].values.tolist()


@live
def test_manual_snapshot_and_its_history(src, press):  # noqa: F811
    src.sql(SIMPLE, FILL)
    settings = src.lake.settings
    at = open_page(settings, "snapshots")
    assert "no snapshots yet" in at.info[0].value
    src.cdc.init(["t"])
    src.sql("DELETE FROM t WHERE id <= 3")
    at = open_page(settings, "snapshots")
    at.text_input[0].input("before *import*")
    click(at, "Take snapshot")
    assert "with 3 new changes" in at.success[0].value and not at.error
    assert (metrics(at)["Snapshots"], metrics(at)["Kept"]) == ("2", "1")
    assert listed(at, "#", "name", "type", "changes") == [[2, "before *import*", "Manual", 3], [1, "—", "First", 0]]
    assert len(at.dataframe) == 1                                  # details only after a click

    press(at)
    assert at.subheader[0].value == r"#2 before \*import\*"
    assert metrics(at) == {"Rows": "4,997", "Inserted": "0", "Updated": "0", "Deleted": "3"}
    assert "kept until you delete it" in text_of(at) and len(at.dataframe) == 1       # in "Technical details"
    at.toggle[0].set_value(True).run()
    assert len(at.dataframe[0].value) == 100                       # the data at that moment
    click(at, "All snapshots")
    assert len(listed(at, "#")) == 2
    press(at), go_to(at, "storage"), go_to(at, "snapshots")
    assert len(listed(at, "#")) == 2                               # every page starts at its summary
    press(at), click(at, "Delete snapshot")
    assert [s.kind for s in history.snapshots(settings.warehouse)] == ["first"] and not at.error


@live
def test_changes_go_from_summary_to_proof(src, press):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    at = open_page(src.lake.settings, "changes")
    assert "No changes have been captured" in at.info[0].value
    src.sql("UPDATE t SET v = 'first' WHERE id = 7", "DELETE FROM t WHERE id = 8")
    src.cdc.run_once()
    src.sql("UPDATE t SET v = 'second' WHERE id = 7")
    src.cdc.run_once()
    xid = src.con.execute("SELECT xmin::text FROM t WHERE id = 7").fetchone()[0]
    at = open_page(src.lake.settings, "changes")
    assert metrics(at) == {"Inserted": "0", "Updated": "2", "Deleted": "1"}
    assert listed(at, "table", "inserted", "updated", "deleted") == [["t", 0, 2, 1]] and len(at.dataframe) == 1

    press(at)
    assert listed(at, "change", "row", "columns changed") == [["Updated", "7", "v"], ["Deleted", "8", "—"],
                                                              ["Updated", "7", "v"]]
    assert len(at.dataframe) == 1 and "table" not in at.dataframe[0].value       # the heading names it
    press(at)
    assert at.dataframe[1].value.values.tolist() == [["v", "first", "second"]]        # only what changed
    facts = dict(at.dataframe[2].value.itertuples(index=False))
    assert facts["Transaction"] == xid and " UTC)" in facts["Committed at (Postgres's clock)"]
    assert at.code[0].value.replace(" ", "").startswith("55")      # "U", the update message
    assert "UPDATE" in text_of(at)
    click(at, "History of this row")
    assert listed(at, "change", "row") == [["Updated", "7"]] * 2 and "row 7" in at.subheader[0].value
    click(at, "Summary")
    assert metrics(at)["Updated"] == "2"


@live
def test_a_snapshot_opens_its_own_changes(src, press):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    for i in (1, 2):
        src.sql(f"UPDATE t SET v = 'x' WHERE id = {i}")
        src.cdc.run_once()
    at = open_page(src.lake.settings, "snapshots")
    press(at), click(at, "See its changes")
    assert at.title[0].value == "Changes" and listed(at, "change", "table", "row") == [["Updated", "t", "2"]]


@live
def test_long_lists_filters_and_periods(src, press):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    src.sql("UPDATE t SET v = 'x' WHERE id <= 24", "DELETE FROM t WHERE id = 30", "TRUNCATE t")
    src.cdc.run_once()
    settings = src.lake.settings
    counted = change_log.count_by_minute(settings)
    assert sum(row[3] for row in counted) == 26 and {row[1] for row in counted} == {"update", "delete", "truncate"}
    assert change_log.count_by_minute(settings, time.time() + 60) == []
    assert change_log.read(settings, "t", since=time.time() + 60) == []
    at = open_page(settings, "changes")
    assert metrics(at)["Table emptied"] == "1"
    at.button_group[0].set_value("Last hour").run()
    assert metrics(at)["Updated"] == "24"
    press(at)
    assert at.subheader[0].value == "t · last hour" and len(listed(at, "change")) == 20
    click(at, "Older")
    assert len(listed(at, "change")) == 6 and next(b for b in at.button if b.label == "Older").disabled
    at.multiselect[0].select("delete").run()
    assert listed(at, "change", "row") == [["Deleted", "30"]]                    # and back on the first page


@live
def test_settings_are_saved(src, press):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], every_s=45)                                 # not one of the choices, still shown
    at = open_page(src.lake.settings, "replication")
    press(at)
    assert at.selectbox(key="cdc_set_every").value == 45
    at.selectbox(key="cdc_set_every").select(300.0)
    at.selectbox(key="cdc_set_retention").select(86400.0)
    click(at, "Save")
    saved = src.cdc.configure()
    assert (saved.every_s, saved.retention_s, saved.history_s) == (300, 86400, 30 * 86400)
    assert "Coming soon" in text_of(at)


@pytest.mark.parametrize("path", ["query", "benchmark"])
def test_mysql_pages_say_coming_soon(tmp_path, path):
    settings = make_settings("mysql://root@127.0.0.1:1", "x", schema="shop", home=tmp_path, kind="mysql")
    assert "Coming soon for MySQL" in text_of(open_page(settings, path))


@pytest.mark.parametrize("path, says", [("snapshots", "no snapshots yet"), ("history", "comes from the database's log"),
                                        ("changes", "No changes have been captured")])
def test_mysql_pages_before_replication(tmp_path, path, says):
    """They are the same pages, also when nothing was set up yet."""
    settings = make_settings("mysql://root@127.0.0.1:1", "x", schema="shop", home=tmp_path, kind="mysql")
    text = text_of(open_page(settings, path))
    assert says in text and "Coming soon" not in text


def test_the_notice_after_an_update_of_pg2lake(tmp_path):
    """Snapshots from before "copied again" had a list of its own fill it, once: what is forgotten later stays forgotten."""
    settings = make_settings("mysql://root@127.0.0.1:1", "x", schema="shop", home=tmp_path, kind="mysql")
    tables = {"parts": history.TableState(copied=True), "orders": history.TableState()}
    saved = history.save(settings.warehouse, history.Snapshot(history.SCHEDULED, 1000.0, 5, status=history.DONE, tables=tables))
    with sqlite3.connect(settings.warehouse / "pg2lake.db") as con:
        con.execute("DROP TABLE cdc_copied_again")                  # as an earlier version left it
    con.close()
    assert "Not everything is listed for parts:" in text_of(open_page(settings, "history"))
    assert history.copied_again(settings.warehouse) == {"parts": 1000.0} and history.snapshot(settings.warehouse, saved.id) == saved
    history.forget_copied_again(settings.warehouse, 2000)
    with history._database(settings.warehouse) as con:
        history._create_copied_again(con)                           # a process that saw it missing, but was slower
    assert not history.copied_again(settings.warehouse)


def test_the_replication_page_without_the_mysql_packages(tmp_path, monkeypatch):
    """It says what to install, instead of an error."""
    from pg2lake.sources import logs

    def missing(settings):
        """They aren't installed."""
        raise ImportError("Replication needs pip install 'pg2lake[mysql]'")

    monkeypatch.setattr(logs, "of", missing)
    settings = make_settings("mysql://root@127.0.0.1:1", "x", schema="shop", home=tmp_path, kind="mysql")
    at = open_page(settings, "replication")
    assert any("pg2lake[mysql]" in e.value for e in at.error)
