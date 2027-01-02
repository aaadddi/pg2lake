"""Result comparison: exact for stored numbers, coarser scale only for computed decimals."""

import datetime as dt
from decimal import Decimal

from pg2lake.query.compare import RunResult, compare


def res(*rows, cols=("x",)):
    return RunResult(engine="t", columns=list(cols), rows=list(rows), times=[0.0])


def same(a, b):
    return compare(res((a,)), res((b,)))[0]


def test_integers_and_stored_decimals_are_exact():
    assert same(22_000_000_001, 22_000_000_001)
    assert not same(22_000_000_001, 22_000_000_002)
    assert not same(Decimal("12.35"), Decimal("12.3"))       # scale 1 < 4: no rounding
    assert not same(Decimal("12.345"), Decimal("12.35"))     # scale 2: exact


def test_computed_decimal_at_coarser_scale():
    # Spark AVG(DECIMAL(15,2)) -> DECIMAL(19,6); Postgres keeps 16 digits.
    assert same(Decimal("25.5220058532573370"), Decimal("25.522006"))
    assert same(Decimal("0.0499994999"), Decimal("0.049999"))   # rounds down at the 7th digit
    assert not same(Decimal("25.5220058532573370"), Decimal("25.522007"))
    assert not same(Decimal("25.5220058532573370"), Decimal("25.522005"))


def test_float_tolerance_unchanged():
    assert same(25.522005853257337, Decimal("25.5220058532573370"))
    assert not same(25.5, 25.6)


def test_arrays():
    assert same([["a"], [None]], [["a"], [None]])
    assert not same([["a"]], ["['a']"])                      # an array in an array isn't its text
    assert not same([[1], [2]], [[1, 2]])
    assert same([1], "[1]") and same([], "[]")               # copies hold array columns as JSON text
    utc = dt.datetime(2024, 1, 1, 1, tzinfo=dt.timezone.utc)
    assert same([[utc]], [[dt.datetime(2024, 1, 1, 1)]])     # dates follow the rules for single values
    assert not same([[utc]], [[dt.datetime(2024, 1, 1, 2)]])
