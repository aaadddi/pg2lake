"""The Snapshots and Changes pages, and what other databases get instead, clicked through with AppTest."""

from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

import pg2lake
from pg2lake.cdc import history
from pg2lake.config import make_settings
from test_app_cdc import click, live
from test_cdc_postgres import FILL, SIMPLE, src  # noqa: F401  (src is a fixture)


def open_page(settings, path):
    """The real app with this connection open, on one page."""
    at = AppTest.from_file(str(Path(pg2lake.__file__).with_name("app.py")), default_timeout=60)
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


@live
def test_manual_snapshot_and_its_history(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    settings = src.lake.settings
    at = open_page(settings, "snapshots")
    assert "no snapshots yet" in at.info[0].value
    src.cdc.init(["t"])
    src.sql("DELETE FROM t WHERE id <= 3")
    at = open_page(settings, "snapshots")
    at.text_input[0].input("before import")
    click(at, "Take snapshot")
    assert "with 3 new changes" in at.success[0].value and not at.error
    listed = at.dataframe[0].value
    assert list(listed["type"]) == ["Manual", "First"] and list(listed["deleted"]) == [3, 0]
    assert list(listed["data"]) == ["kept", "available"] and listed["name"][0] == "before import"
    assert len(at.dataframe[-1].value) == 100                      # the data at that moment
    click(at, "Delete snapshot")
    assert [s.kind for s in history.snapshots(settings.warehouse)] == ["first"]


@live
def test_a_change_shows_its_log_entry(src):  # noqa: F811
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
    assert list(at.dataframe[0].value["what changed"]) == ["v: first → second", "row removed", "v: row 7 → first"]
    details = at.dataframe[1].value.set_index("column")
    assert tuple(details.loc["v"]) == ("first", "second", "✓") and details.loc["n"]["changed"] == ""

    click(at, "See the log entry")
    facts = dict(at.dataframe[2].value.itertuples(index=False))
    assert facts["Transaction"] == xid and " UTC)" in facts["Committed at (Postgres's clock)"]
    assert at.code[0].value.replace(" ", "").startswith("55")      # "U", the update message
    assert "UPDATE" in text_of(at)

    click(at, "History of this row")
    assert list(at.dataframe[0].value["row"]) == ["7", "7"]


@live
def test_a_snapshot_opens_its_own_changes(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    for i in (1, 2):
        src.sql(f"UPDATE t SET v = 'x' WHERE id = {i}")
        src.cdc.run_once()
    at = open_page(src.lake.settings, "snapshots")
    click(at, "See its changes")
    assert at.title[0].value == "Changes" and list(at.dataframe[0].value["row"]) == ["2"]


@live
def test_settings_are_saved(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], every_s=45)                                 # not one of the choices, still shown
    at = open_page(src.lake.settings, "replication")
    assert at.selectbox(key="cdc_set_every").value == 45
    at.selectbox(key="cdc_set_every").select(300.0)
    at.selectbox(key="cdc_set_retention").select(86400.0)
    click(at, "Save")
    saved = src.cdc.configure()
    assert (saved.every_s, saved.retention_s, saved.history_s) == (300, 86400, 30 * 86400)
    assert "Coming soon" in text_of(at)


@pytest.mark.parametrize("path", ["replication", "snapshots", "changes", "query", "benchmark"])
def test_mysql_pages_say_coming_soon(tmp_path, path):
    settings = make_settings("mysql://root@127.0.0.1:1", "x", schema="shop", home=tmp_path, kind="mysql")
    assert "Coming soon for MySQL" in text_of(open_page(settings, path))
