"""The History page: every change in the source, filtered by time frame, kind, table and row."""

import time
from datetime import datetime, timedelta

from test_app_cdc import click, live
from test_app_history import go_to, metrics, open_page, text_of
from test_cdc_postgres import FILL, SIMPLE, src  # noqa: F401  (src is a fixture)

from pg2lake.cdc import change_log
from pg2lake.connection.config import make_settings


def listed(at):
    """[change, table or None, row, what changed] of every line."""
    return [[r["change"], r.get("table"), r["row"], r["what changed"]] for d in at.dataframe for r in d.value.to_dict("records")]


@live
def test_filters_and_details(src, press):  # noqa: F811
    src.sql(SIMPLE, FILL, "CREATE TABLE u (id int PRIMARY KEY, w text)")
    at = open_page(src.lake.settings, "history")
    assert "once a table is replicated" in at.info[0].value and any(b.label == "Set up replication" for b in at.button)
    src.cdc.init(["t", "u"])
    go_to(at, "history")
    assert "Nothing has changed since" in at.info[0].value
    src.sql("UPDATE t SET v = 'first' WHERE id = 7", "INSERT INTO u VALUES (1, 'new')")
    src.cdc.run_once()
    time.sleep(1.1)
    middle = time.time()
    time.sleep(1.1)
    src.sql("UPDATE t SET v = 'second' WHERE id = 7", "DELETE FROM t WHERE id = 8")
    src.cdc.run_once()

    s = src.lake.settings
    assert [len(change_log.read(s, "t", since=a, until=b)) for a, b in ((None, middle), (middle, None), (middle, middle))] == [1, 2, 0]
    assert sum(c[3] for c in change_log.count_by_minute(s, until=middle)) == 2
    go_to(at, "history")
    assert metrics(at) == {"Inserted": "1", "Updated": "2", "Deleted": "1"}
    everything = [["Deleted", "t", "8", "v: row 8, n: 10.00"], ["Updated", "t", "7", "v: first → second"],
                  ["Inserted", "u", "1", "w: new"], ["Updated", "t", "7", "v: row 7 → first"]]
    assert [r[:3] for r in listed(at)] == [r[:3] for r in everything]
    assert [r[3] for r in listed(at)][1:3] == ["v: first → second", "w: new"]
    assert at.subheader[0].value == f"{datetime.now():%A}, {datetime.now().day} {datetime.now():%B %Y}"

    at.button_group(key="history_kinds").set_value(["insert", "delete"]).run()
    assert [r[0] for r in listed(at)] == ["Deleted", "Inserted"] and set(metrics(at)) == {"Inserted", "Deleted"}
    at.button_group(key="history_kinds").set_value([]).run()
    at.selectbox(key="history_table").set_value("u").run()
    assert listed(at) == [["Inserted", None, "1", "w: new"]]
    at.selectbox(key="history_table").set_value("All tables").run()

    at.button_group(key="history_period").set_value("Custom").run()
    assert not at.exception and len(listed(at)) == 4                       # the last day
    at.session_state["history_to"] = datetime.now() - timedelta(hours=2)
    at.run()
    assert "No changes match" in at.info[0].value
    at.session_state["history_from"] = datetime.now()
    at.run()
    assert "ends before it starts" in at.warning[0].value

    at.button_group(key="history_period").set_value("Last hour").run()
    press(at, 1)
    click(at, "History of this row")
    assert [r[:3] for r in listed(at)] == [["Updated", None, "7"]] * 2 and at.text_input(key="history_key").value == "7"


@live
def test_a_long_history_has_pages(src):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    src.sql("UPDATE t SET v = 'x' WHERE id <= 120")
    src.cdc.run_once()
    at = open_page(src.lake.settings, "history")
    seen = [r[2] for r in listed(at)]
    click(at, "Older")
    seen += [r[2] for r in listed(at)]
    click(at, "Older")
    seen += [r[2] for r in listed(at)]
    assert sorted(map(int, seen)) == list(range(1, 121)) and next(b for b in at.button if b.label == "Older").disabled


def test_other_databases_say_so(tmp_path):
    at = open_page(make_settings("mysql://me@localhost:1/x", schema="x", home=tmp_path, kind="mysql"), "history")
    assert "Coming soon for MySQL" in text_of(at)
