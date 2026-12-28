"""The change-folding rules and the pgoutput decoder, without a database."""

import struct

import pytest

from pg2lake.cdc.batch import Batch, SchemaChanged
from pg2lake.sources.postgres.pgoutput import (UNCHANGED, Begin, Commit, Delete, Insert, Relation, Truncate, Update, decode,
                                  lsn_to_int, lsn_to_str)

COLS = (("id", 23, -1), ("v", 25, -1), ("big", 25, -1))


def fold(*changes, applied=0, commit=100, columns=COLS):
    b = Batch("public", {"t": COLS}, {"t": [0]}, {"t": applied})
    for m in (Begin(commit), Relation(1, "public", "t", columns), *changes, Commit(commit + 10)):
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


def test_decoder():
    text = lambda s: b"t" + struct.pack("!I", len(s.encode())) + s.encode()  # noqa: E731
    assert decode(b"B" + struct.pack("!QqI", 7, 0, 1)) == Begin(7, 946_684_800_000_000, 1)
    assert decode(b"C" + struct.pack("!BQQq", 0, 7, 9, 0)) == Commit(9)
    rel = b"R" + struct.pack("!I", 5) + b"s\0t\0d" + struct.pack("!H", 1) + b"\x01id\0" + struct.pack("!Ii", 23, -1)
    assert decode(rel) == Relation(5, "s", "t", (("id", 23, -1),))
    row = struct.pack("!H", 3) + text("é") + b"n" + b"u"
    assert decode(b"I" + struct.pack("!I", 5) + b"N" + row) == Insert(5, ["é", None, UNCHANGED])
    assert decode(b"U" + struct.pack("!I", 5) + b"K" + row + b"N" + row).old == ["é", None, UNCHANGED]
    assert decode(b"U" + struct.pack("!I", 5) + b"N" + row).old is None
    assert decode(b"T" + struct.pack("!IBII", 2, 0, 5, 6)) == Truncate((5, 6))
    assert decode(b"O" + bytes(9)) is None
    with pytest.raises(ValueError):
        decode(b"?")
    assert lsn_to_str(lsn_to_int("16/B374D848")) == "16/B374D848"
