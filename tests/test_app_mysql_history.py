"""The Snapshots, History and Changes pages for MySQL, clicked through with Streamlit's AppTest. They are the same pages as for
Postgres (test_app_history.py). Needs a disposable MySQL, see test_mysql_first_copy.py."""

import json

import pytest

pytest.importorskip("pymysql")
pytest.importorskip("pymysqlreplication")

from test_app_cdc import click  # noqa: E402
from test_app_history import listed, metrics, open_page, text_of  # noqa: E402
from test_app_mysql_replication import db  # noqa: E402, F401  (a fixture)
from test_mysql_first_copy import needs_mysql  # noqa: E402

from pg2lake.cdc import change_log, history  # noqa: E402
from pg2lake.sources.mysql import replication as checks  # noqa: E402
from pg2lake.ui.views import change_details  # noqa: E402

pytestmark = [pytest.mark.filterwarnings("ignore::DeprecationWarning"), needs_mysql]


def everything(at):
    """All text of the page, with the names of closed sections."""
    return "\n".join([text_of(at), *(e.label for e in at.expander)])


def test_a_snapshot_by_hand_and_its_data(db, press):  # noqa: F811
    db.cdc.init(["orders"])
    db.execute("DELETE FROM orders WHERE id > -4")
    at = open_page(db.settings, "snapshots")
    at.text_input[0].input("before import")
    click(at, "Take snapshot")
    assert "with 3 new changes" in at.success[0].value and not at.error
    assert listed(at, "#", "name", "type", "changes") == [[2, "before import", "Manual", 3], [1, "—", "First", 0]]
    assert "copied again" not in at.dataframe[0].value
    press(at)
    assert metrics(at) == {"Rows": "197", "Inserted": "0", "Updated": "0", "Deleted": "3"}
    text = everything(at)
    assert "by MySQL's clock" in text and "Position in MySQL's log" in text and "Postgres" not in text
    at.toggle[0].set_value(True).run()
    assert len(at.dataframe[0].value) == 100
    click(at, "All snapshots"), press(at, 1)
    at.toggle[0].set_value(True).run()
    assert metrics(at)["Rows"] == "200" and not at.error                    # as it was before


@pytest.mark.parametrize("page", ["changes", "history"])
def test_a_change_and_its_proof(db, press, page):  # noqa: F811
    """What MySQL sent, decoded again from the stored bytes, next to what the page shows."""
    db.cdc.init(["orders", "no key"])
    db.execute("UPDATE orders SET v = 7 WHERE id = -3")
    db.cdc.run_once()
    at = open_page(db.settings, page)
    if page == "changes":
        assert metrics(at) == {"Inserted": "0", "Updated": "1", "Deleted": "0"}
        press(at)
    assert "Not everything is listed" not in text_of(at)
    press(at)
    text = everything(at)
    assert "Proof from MySQL's log" in text and "What MySQL sent: UPDATE" in text and "Postgres" not in text
    values, facts, sent = [d.value for d in at.dataframe[1:4]]
    assert values.values.tolist() == [["v", "3", "7"]]
    assert sent.values.tolist() == [["id", "-3", "-3"], ["v", "3", "7"]]
    facts = dict(facts.itertuples(index=False))
    assert "Committed at (MySQL's clock)" in facts and "Transaction" not in facts and ":" in facts["Position in the log"]
    change = change_log.read(db.settings, "orders")[0]
    assert at.code[0].value == change.raw_message.hex(" ")
    kept = json.loads(change_details._as_json(db.settings, change))
    assert kept["transaction_id"] is None and bytes.fromhex(kept["table_description_hex"]) == change.description


def test_other_changes_and_their_proof(db, press):  # noqa: F811
    """A table without a primary key, a table that was emptied, and a change from before the descriptions were saved."""
    db.cdc.init(["orders", "no key"])
    db.execute("DELETE FROM `no key` WHERE id = -4")
    db.cdc.run_once()
    db.execute("TRUNCATE orders")
    db.cdc.run_once()
    at = open_page(db.settings, "history")
    press(at)
    assert "What MySQL sent: TRUNCATE" in text_of(at) and "All rows were removed" in text_of(at)
    at.run(), press(at, 1)
    assert "What MySQL sent: DELETE" in text_of(at) and at.dataframe[-1].value.values.tolist() == [["id", "-4"], ["v", "4"]]
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(change_log, "FIELDS", change_log.FIELDS.replace("description", "NULL"))
        at.run(), press(at, 1)
    assert "only the bytes can be shown" in text_of(at) and "What MySQL sent" not in text_of(at) and at.code[0].value


def test_a_table_that_was_copied_again(db, press):  # noqa: F811
    """A foreign key changed rows that MySQL doesn't log, before 9.6. The pages say that the list isn't complete."""
    db.execute("CREATE TABLE parts (id INT PRIMARY KEY, o INT, FOREIGN KEY (o) REFERENCES orders (id) ON DELETE CASCADE)")
    db.execute("INSERT INTO parts VALUES (1, -1), (2, -2)")
    db.cdc.init(["orders", "parts"])
    db.execute("DELETE FROM orders WHERE id = -1")
    db.cdc.run_once()
    logged = checks.logs_cascades(db.connection)
    for page in ("history", "changes"):
        assert ("Not everything is listed for parts" in text_of(open_page(db.settings, page))) != logged
    at = open_page(db.settings, "snapshots")
    assert ("copied again" in at.dataframe[0].value) != logged
    again = [n for n, s in enumerate(history.snapshots(db.settings.warehouse)) if any(t.copied for t in s.tables.values())]
    assert bool(again) != logged
    if again:
        assert at.dataframe[0].value["copied again"][again[0]] == "parts"
        press(at, again[0])
        assert "Copied again as a whole: parts" in text_of(at)
