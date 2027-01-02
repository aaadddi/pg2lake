"""The names from before "the doctor" became table maintenance (issue 116) still work, and say what the new one is."""

import json

import pytest

from pg2lake.api import Lake
from pg2lake.cli import common, main
from pg2lake.maintenance import repair

from lake_fixture import build_lake


def without_ages(report):
    """A report without the details of its checks: they have the age of each snapshot, which goes on between two calls."""
    return report | {"checks": [{k: v for k, v in check.items() if k != "details"} for check in report["checks"]]}


@pytest.fixture
def lake(tmp_path, monkeypatch):
    """A lake with one Iceberg table `t`, which the command uses too."""
    settings = build_lake(tmp_path / "out", tmp_path / "warehouse")[0]
    monkeypatch.setattr(common, "make_settings", lambda **_: settings)
    return settings


def test_the_old_command_gives_the_same_json_and_a_note(lake, capsys):
    """The note goes to stderr: a script that reads the JSON must not notice anything."""
    main.main(["maintenance", "t", "--json"])
    new = capsys.readouterr()
    main.main(["doctor", "t", "--json"])
    old = capsys.readouterr()
    reports = [[without_ages(r) for r in json.loads(said.out)] for said in (old, new)]
    assert reports[0] == reports[1] and reports[0][0]["table"] == "t"
    assert new.err == "" and "`pg2lake doctor` is now `pg2lake maintenance`" in old.err


def test_the_old_command_still_repairs(lake, capsys):
    """Every option works under the old name, and the run is in the same history."""
    main.main(["doctor", "t", "--apply", "--retention", "0"])
    assert "data identical before and after" in capsys.readouterr().out
    assert len(repair.history(lake.warehouse, "t")) == 1


def test_the_old_method_gives_the_same_report(lake):
    """`lake.doctor()` warns, and passes its options on."""
    python = Lake(lake)
    new = python.maintenance("t", small_file_size=1)
    with pytest.warns(FutureWarning, match=r"lake\.maintenance\(\)"):
        old = python.doctor("t", small_file_size=1)
    assert without_ages(old) == without_ages(new) != without_ages(python.maintenance("t"))
