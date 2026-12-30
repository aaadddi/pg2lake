"""The change-folding rules and the pgoutput decoder, without a database."""

import struct

import pytest

from pg2lake.cdc.batch import Batch, SchemaChanged
from pg2lake.sources.postgres.pgoutput import (UNCHANGED, Begin, Commit, Delete, Insert, Relation, Truncate, Update, decode,
                                  lsn_to_int, lsn_to_str)

COLS = (("id", 23, -1), ("v", 25, -1), ("big", 25, -1))


def fold(*changes, applied=0, commit=100, columns=COLS, keys=(0,), identity=(0,)):
    b = Batch("public", {"t": COLS}, {"t": list(keys)}, {"t": applied})
    for m in (Begin(commit), Relation(1, "public", "t", columns, identity), *changes, Commit(commit + 10)):
        b.add(m)
    return b


def rows(b):
    return {k: r and (r.values, r.origin) for k, r in b.tables["t"].rows.items()}


def test_last_version_wins():
    b = fold(Insert(1, ["1", "a", "x"]), Update(1, None, ["1", "b", "x"]), Insert(1, ["2", "c", None]),
             Delete(1, ["2", None, None]))
    assert rows(b) == {("1",): (["1", "b", "x"], None), ("2",): None}
    assert (b.end_lsn, b.transactions, b.tables["t"].changes) == (110, 1, 4)


def test_delete_then_insert_keeps_the_row():
    assert rows(fold(Delete(1, ["1", None, None]), Insert(1, ["1", "new", None]))) == {("1",): (["1", "new", None], None)}


def test_unchanged_large_value_comes_from_the_copy_or_the_batch():
    from_copy = fold(Update(1, None, ["1", "b", UNCHANGED]))
    assert rows(from_copy) == {("1",): (["1", "b", UNCHANGED], ("1",))}
    from_batch = fold(Insert(1, ["1", "a", "large"]), Update(1, None, ["1", "b", UNCHANGED]))
    assert rows(from_batch) == {("1",): (["1", "b", "large"], None)}


def test_key_change_remembers_where_the_large_value_is():
    b = fold(Update(1, ["1", None, None], ["2", "b", UNCHANGED]), Update(1, ["2", None, None], ["3", "c", UNCHANGED]))
    assert rows(b) == {("1",): None, ("2",): None, ("3",): (["3", "c", UNCHANGED], ("1",))}


def test_swapped_keys():
    b = fold(Update(1, ["1", None, None], ["9", "a", UNCHANGED]), Update(1, ["2", None, None], ["1", "b", UNCHANGED]),
             Update(1, ["9", None, None], ["2", "a", UNCHANGED]))
    assert rows(b) == {("1",): (["1", "b", UNCHANGED], ("2",)), ("9",): None, ("2",): (["2", "a", UNCHANGED], ("1",))}


def test_truncate_forgets_earlier_changes():
    b = fold(Insert(1, ["1", "a", None]), Truncate((1,)), Insert(1, ["2", "b", None]))
    assert b.tables["t"].truncated and list(b.tables["t"].rows) == [("2",)]


def test_transactions_the_copy_already_holds_are_skipped():
    assert fold(Insert(1, ["1", "a", None]), applied=110).tables == {}
    assert fold(Insert(1, ["1", "a", None]), applied=100).tables != {}


def test_schema_change_is_reported_only_when_it_is_new():
    more = (*COLS, ("extra", 23, -1))
    with pytest.raises(SchemaChanged, match="added extra"):
        fold(columns=more)
    fold(columns=more, applied=110)
    with pytest.raises(SchemaChanged, match="type changed: v"):
        fold(columns=(COLS[0], ("v", 23, -1), COLS[2]))


def test_rows_identified_by_other_columns_stop_it():
    """Such a deleted row arrives without the key the copy is matched by, so it would silently stay in the copy."""
    gone = Delete(1, [None, "a", None])
    with pytest.raises(SchemaChanged, match="identifies the rows of t by v, not by id"):
        fold(gone, identity=(1,))
    with pytest.raises(SchemaChanged, match="by no column"):
        fold(gone, identity=())
    with pytest.raises(SchemaChanged, match="by id, not by complete rows"):
        fold(gone, keys=())
    assert rows(fold(Delete(1, ["1", "a", None]), identity=None)) == {("1",): None}       # complete rows have the key too
    assert fold(gone, identity=(1,), applied=110).tables == {}                            # the copy holds it already


def test_an_unusable_definition_still_counts_for_later_changes():
    """Postgres sends a table's definition once. It may come with a transaction the copy already holds."""
    b = fold(Delete(1, [None, "a", None]), identity=(1,), applied=110)
    b.add(Begin(120))
    with pytest.raises(SchemaChanged, match="identifies the rows of t by v"):
        b.add(Delete(1, [None, "b", None]))


@pytest.mark.parametrize("change", [Delete(1, [None, "a", None]), Update(1, [None, "a", None], ["1", "b", None]),
                                    Insert(1, [None, "a", None])])
def test_a_row_without_its_key_stops_it(change):
    with pytest.raises(SchemaChanged, match="row of t arrived without its primary key"):
        fold(change)


def test_decoder():
    text = lambda s: b"t" + struct.pack("!I", len(s.encode())) + s.encode()  # noqa: E731
    assert decode(b"B" + struct.pack("!QqI", 7, 0, 1)) == Begin(7, 946_684_800_000_000, 1)
    assert decode(b"C" + struct.pack("!BQQq", 0, 7, 9, 0)) == Commit(9)
    rel = lambda how: (b"R" + struct.pack("!I", 5) + b"s\0t\0" + how + struct.pack("!H", 2) + b"\0v\0"  # noqa: E731
                       + struct.pack("!Ii", 25, -1) + b"\x01id\0" + struct.pack("!Ii", 23, -1))
    assert decode(rel(b"d")) == decode(rel(b"i")) == Relation(5, "s", "t", (("v", 25, -1), ("id", 23, -1)), (1,))
    assert decode(rel(b"f")).identity is None
    row = struct.pack("!H", 3) + text("é") + b"n" + b"u"
    assert decode(b"I" + struct.pack("!I", 5) + b"N" + row) == Insert(5, ["é", None, UNCHANGED])
    assert decode(b"U" + struct.pack("!I", 5) + b"K" + row + b"N" + row).old == ["é", None, UNCHANGED]
    assert decode(b"U" + struct.pack("!I", 5) + b"N" + row).old is None
    assert decode(b"T" + struct.pack("!IBII", 2, 0, 5, 6)) == Truncate((5, 6))
    assert decode(b"O" + bytes(9)) is None
    with pytest.raises(ValueError):
        decode(b"?")
    assert lsn_to_str(lsn_to_int("16/B374D848")) == "16/B374D848"
