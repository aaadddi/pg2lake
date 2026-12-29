"""The line between replication and the kind of database it reads from (sources/logs.py), without a database."""

import ast
import inspect
import re
from pathlib import Path

import pytest

import pg2lake
from pg2lake.cdc import state
from pg2lake.sources import SOURCES, changes, logs
from pg2lake.sources.changes import LogStatus

PACKAGE = Path(pg2lake.__file__).parent
# Outside sources/, only these use the files of one source: queries on the live Postgres, and a pasted MySQL URL.
KNOWN = {"query/compare.py", "query/benchmark.py", "ui/views/home.py"}


def imports(path: Path) -> set[str]:
    """What a file of pg2lake imports from it, as full names such as pg2lake.sources.postgres.log."""
    package, found = ["pg2lake", *path.relative_to(PACKAGE).parent.parts], set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.ImportFrom):
            start = package[:len(package) - node.level + 1] if node.level else []
            module = ".".join([*start, *([node.module] if node.module else [])])
            found |= {f"{module}.{name.name}" for name in node.names}
    return found


def uses(path: Path, kind: str) -> bool:
    """Does the file import anything from the folder of this source?"""
    return any(f"{name}.".startswith(f"pg2lake.sources.{kind}.") for name in imports(path))


@pytest.mark.parametrize("kind", SOURCES)
def test_only_shared_files_of_sources_use_a_source(kind):
    """Everything else goes through sources and logs.py. This is what lets another kind of source be added."""
    shared, own = {"sources/__init__.py", "sources/logs.py", "sources/query.py"}, f"sources/{kind}/"
    users = {path.relative_to(PACKAGE).as_posix() for path in PACKAGE.rglob("*.py") if uses(path, kind)}
    assert {u for u in users if not u.startswith(own)} <= shared | KNOWN
    assert "sources/__init__.py" in users                     # else this test looks in the wrong place


@pytest.mark.parametrize("kind", logs.LOGS)
def test_each_log_module_provides_what_logs_py_lists(kind):
    """Every name in the docstring's list exists, and functions take the arguments given there."""
    module, listed = logs.get(kind), re.findall(r"^    (\w+)(?:\(([^)]*)\))?(?:,| {2,}|$)", logs.__doc__, re.M)
    assert len(listed) > 15
    for name, arguments in listed:
        assert hasattr(module, name), name
        if arguments:
            want = [a.split("=")[0].strip() for a in arguments.split(",")]
            assert len(inspect.signature(getattr(module, name)).parameters) == len(want), name


def test_unknown_kind():
    """The error names the kinds there are."""
    with pytest.raises(ValueError, match="oracle.*postgres"):
        logs.get("oracle")


def test_position_text_goes_both_ways():
    """A table's position is stored as text and must come back the same."""
    log = logs.get("postgres")
    assert log.position_number(log.position_text(0x16B374D848)) == 0x16B374D848


def test_log_status():
    """Only deleted changes need a new first snapshot."""
    assert LogStatus(LogStatus.MISSING, None).lost and LogStatus(LogStatus.LOST, 0).lost
    assert not LogStatus("reserved", 5).lost


def test_a_plan_without_postgres_fields(tmp_path):
    """Other kinds have no slot or publication, and a saved plan comes back as it was."""
    plan = state.Pipeline(columns={"t": [["id", 3, 0]]}, types={"t": ["int"]}, keys={"t": [0]})
    state.save(tmp_path, plan)
    assert state.load(tmp_path) == plan and not plan.slot


def test_unchanged_is_one_object():
    """It is compared with `is`, so the decoder and the folding must share it."""
    from pg2lake.cdc import batch, values
    from pg2lake.sources.postgres import pgoutput

    assert batch.UNCHANGED is pgoutput.UNCHANGED is values.UNCHANGED is changes.UNCHANGED
