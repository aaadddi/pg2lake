"""How the tests are divided into the jobs of .github/workflows/tests.yml, and how many rounds the long random ones do.

    uv run pytest --part "MySQL, changes"

Every test is in exactly one part: the first one with a pattern for it, or else the last one. So a new test runs without
being named here. The summary of a run on GitHub shows the time per file, to divide them again when a part gets long.
"""

import os
from fnmatch import fnmatchcase

ELSE = "everything else"
PARTS = {                                      # a pattern is a file, or a file::test
    "MySQL, random tests and pages": ["test_mysql_*.py::test_random_*", "test_mysql_*.py::test_killed_*", "test_app_mysql_*.py"],
    "MySQL, foreign keys": ["test_mysql_cascades.py"],
    "MySQL, changes": ["test_mysql_cdc.py", "test_mysql_collector.py"],
    "MySQL, verify": ["test_mysql_verify.py", "test_mysql_hidden.py"],
    "replication, S3 and moving": ["test_cdc_s3.py", "test_cdc_move.py"],
    "replication": ["test_cdc_*.py", "test_app_*.py"],
    ELSE: [],
}


def part_of(file: str, test: str) -> str:
    """The part that a test is in."""
    for part, patterns in PARTS.items():
        for pattern in patterns:
            in_file, _, name = pattern.partition("::")
            if fnmatchcase(file, in_file) and (not name or fnmatchcase(test, name)):
                return part
    return ELSE


def may_have(part: str, file: str) -> bool:
    """Whether a file can have tests of this part. The others aren't even read: one may need a server that isn't there."""
    for other, patterns in PARTS.items():
        for pattern in patterns:
            in_file, _, name = pattern.partition("::")
            if fnmatchcase(file, in_file):
                if other == part:
                    return True
                if not name:                   # the whole rest of the file is in the other part
                    return False
    return part == ELSE


def rounds(full: int, short: int) -> int:
    """How often a long random test repeats: PG2LAKE_TEST_SHORT is set for pull requests, and not for the run at night."""
    return short if os.environ.get("PG2LAKE_TEST_SHORT") else full
