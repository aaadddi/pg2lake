"""tests/parts.py: every test runs in exactly one job of the workflow on GitHub."""

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest
from parts import ELSE, PARTS, may_have, part_of, rounds

TESTS = Path(__file__).parent
WORKFLOW = TESTS.parent / ".github" / "workflows" / "tests.yml"


def functions():
    """(file, test) of every test function."""
    return [(path.name, name) for path in sorted(TESTS.glob("test_*.py"))
            for name in re.findall(r"^def (test_\w+)", path.read_text(), re.MULTILINE)]


def test_every_part_has_a_job():
    """Else its tests would never run on GitHub. The job that repeats tests with S3 isn't a part."""
    complete = WORKFLOW.read_text().split("  complete:")[1]
    assert sorted(re.findall(r"^          - name: (.+)$", complete, re.MULTILINE)) == sorted([*PARTS, "replication to S3"])


def test_every_pattern_finds_something():
    """A file or test that was renamed would silently move to another part."""
    for part, patterns in PARTS.items():
        for pattern in patterns:
            assert any(part_of(*f) == part and re.match(re.escape(pattern).replace(r"\*", ".*"),
                                                        "::".join(f) if "::" in pattern else f[0]) for f in functions()), pattern


def test_no_file_with_tests_of_a_part_is_left_out():
    """The files that a part doesn't read have none of its tests."""
    for file, test in functions():
        assert may_have(part_of(file, test), file), (file, test)
    assert part_of("test_new.py", "test_a") == ELSE and may_have(ELSE, "test_new.py")
    assert not may_have(ELSE, "test_cdc_s3.py") and not may_have("replication", "test_spark.py")


@pytest.mark.parametrize("part", ["MySQL, random tests and pages", "MySQL, changes"])
def test_pytest_collects_a_part(part):
    """Two parts that share files."""
    done = subprocess.run([sys.executable, "-m", "pytest", "--collect-only", "-q", "--part", part, str(TESTS)],
                          capture_output=True, text=True, timeout=120, cwd=TESTS.parent, env=without_options())
    assert done.returncode == 0, done.stdout + done.stderr
    assert set(re.findall(r"^tests/(test_\w+\.py)::(\w+)", done.stdout, re.MULTILINE)) == {f for f in functions() if part_of(*f) == part}


def test_an_unknown_part(tmp_path):
    """A spelling mistake must not run nothing."""
    done = subprocess.run([sys.executable, "-m", "pytest", "--collect-only", "--part", "MySQL", str(TESTS)],
                          capture_output=True, text=True, timeout=120, cwd=TESTS.parent, env=without_options())
    assert done.returncode == 4 and "invalid choice" in done.stderr


def without_options():
    """The environment without the options of the workflow: this pytest must not write its results over the real ones."""
    return {k: v for k, v in os.environ.items() if k != "PYTEST_ADDOPTS"}


def test_rounds(monkeypatch):
    """Short only when asked."""
    monkeypatch.delenv("PG2LAKE_TEST_SHORT", raising=False)
    assert rounds(25, 10) == 25
    monkeypatch.setenv("PG2LAKE_TEST_SHORT", "")
    assert rounds(25, 10) == 25
    monkeypatch.setenv("PG2LAKE_TEST_SHORT", "1")
    assert rounds(25, 10) == 10
