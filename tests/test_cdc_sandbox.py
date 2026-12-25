"""The CDC sandbox's pacing and options (no Docker needed; `run --check-wal` checks it against a real Postgres)."""

import argparse
import importlib.util
import sys
from pathlib import Path

import pytest

_spec = importlib.util.spec_from_file_location("cdc_sandbox", Path(__file__).parents[1] / "scripts" / "cdc_sandbox.py")
sandbox = importlib.util.module_from_spec(_spec)
sys.modules["cdc_sandbox"] = sandbox
_spec.loader.exec_module(sandbox)


def test_steady_is_evenly_spaced():
    assert [sandbox.due(i, 10, "steady", 10) for i in (0, 1, 100)] == [0, 0.1, 10]


def test_burst_keeps_the_average_rate_but_leaves_gaps():
    times = [sandbox.due(i, 100, "burst", 10) for i in range(3000)]
    assert times == sorted(times)
    for cycle in range(3):
        in_cycle = [t - cycle * 10 for t in times if cycle * 10 <= t < (cycle + 1) * 10]
        assert len(in_cycle) == 1000 and max(in_cycle) < 2


def test_weights():
    assert sandbox.parse_weights("insert=3,delete", sandbox.KINDS) == {"insert": 3, "delete": 1}
    for bad in ("upsert=1", "insert=x", "insert=-1", "insert=0", "insert=nan"):
        with pytest.raises(argparse.ArgumentTypeError):
            sandbox.parse_weights(bad, sandbox.KINDS)


def test_ops_need_a_duration():
    with pytest.raises(SystemExit):
        sandbox.main(["run", "--ops", "10", "--duration", "0"])


def test_deleted_keys_are_never_handed_out_again():
    keys, r = sandbox.Keys([(i,) for i in range(50)]), sandbox.random.Random(1)
    assert sorted(keys.take(r)[0] for _ in range(50)) == list(range(50))
    assert keys.take(r) is None and keys.pick(r, 0.5) is None
