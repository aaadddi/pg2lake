"""scripts/ci_summary.py: the summary of real pytest runs, as GitHub shows it on the page of a run."""

import html
import os
import subprocess
import sys
from pathlib import Path

SCRIPTS = str(Path(__file__).parents[1] / "scripts")
sys.path.insert(0, SCRIPTS)
import ci_summary as script  # noqa: E402

sys.path.remove(SCRIPTS)

EXAMPLES = '''
import time
import pytest

@pytest.fixture
def broken():
    raise OSError("no server")

@pytest.fixture
def slow():
    time.sleep(0.3)

def test_slow(slow): pass
def test_fine(): pass
def test_error(broken): pass
@pytest.mark.parametrize("v", ["a|b"])
def test_wrong(v): assert v == "<b>", "first line\\n\\n\\n# not a heading"
@pytest.fixture
def skips_late():
    time.sleep(0.6)
    pytest.skip("needs | a server")
def test_skipped(skips_late): pass
'''


def run(folder, code):
    """Run pytest on some code, as the workflow does, and give the JUnit file."""
    (folder / "test_examples.py").write_text(code)
    environment = {k: v for k, v in os.environ.items() if k != "PYTEST_ADDOPTS"}
    subprocess.run([sys.executable, "-m", "pytest", "-q", "-o", "junit_family=xunit1", "--junitxml=results.xml", "test_examples.py"],
                   cwd=folder, capture_output=True, timeout=60, env=environment)
    return folder / "results.xml"


def test_every_outcome(tmp_path, capsys):
    """The numbers, both kinds of failures, the slowest test first, and the reason of a skipped one."""
    results = script.read(run(tmp_path, EXAMPLES))
    assert {r.name: r.outcome for r in results} == {"test_slow": "passed", "test_fine": "passed", "test_error": "error",
                                                    "test_wrong[a|b]": "failed", "test_skipped": "skipped"}
    assert script.main([str(tmp_path / "results.xml"), "--title", "examples"]) == 0
    text = capsys.readouterr().out
    assert text.startswith("### examples\n") and "| 2 | 1 | 1 | 1 |" in text
    assert "OSError: no server" in html.unescape(text) and "needs &#124; a server" in text
    slowest = html.unescape(text[text.index("Slowest tests"):])           # the time of fixtures counts, also before a skip
    assert slowest.index("test_skipped") < slowest.index("test_slow") < slowest.index("test_fine")
    (per_file,) = [line for line in slowest.splitlines() if line.endswith("| <code>test_examples.py</code> |")]
    assert "| 4 | 1 |" in per_file and float(per_file.split()[1]) >= 0.9


def test_a_message_cannot_break_the_page(tmp_path):
    """Signs of HTML and Markdown in a failure stay text, and no empty line ends the block it is in."""
    text = script.summary("examples", script.read(run(tmp_path, EXAMPLES)))
    assert "<b>" not in text and "&lt;b&gt;" in text and "a&#124;b" in text
    for block in text.split("<pre>")[1:]:
        assert all(line.strip() for line in block.split("</pre>")[0].splitlines())


def test_a_file_that_cannot_be_imported(tmp_path):
    """It has no tests, but it is a failure with the name of the file."""
    (result,) = script.read(run(tmp_path, "import nothing_like_this"))
    assert result.outcome == "error" and "test_examples" in result.file and "nothing_like_this" in result.problems[0].text


TWO_PROBLEMS = '''
import time
import pytest

@pytest.fixture
def slow():
    time.sleep(0.4)
    yield
    time.sleep(0.4)
    raise OSError("clean-up failed")

@pytest.fixture
def broken(slow): raise OSError("set-up failed")

def test_body_and_clean_up(slow): assert False, "body failed"
def test_set_up_and_clean_up(broken): pass
def test_between(): time.sleep(0.6)
'''


def test_two_problems_in_one_test(tmp_path):
    """Both are shown, but it is one test, with all of its time."""
    results = script.read(run(tmp_path, TWO_PROBLEMS))
    assert {r.name: [p.outcome for p in r.problems] for r in results} == {
        "test_body_and_clean_up": ["failed", "error"], "test_set_up_and_clean_up": ["error", "error"], "test_between": []}
    text = html.unescape(script.summary("examples", results))
    assert "| 1 | 1 | 1 | 0 |" in text and "| 3 | 0 | <code>test_examples.py</code> |" in text
    shown = [line.removeprefix("E").strip() for line in text.splitlines() if line.startswith("E ")]
    assert shown.count("AssertionError: body failed") == shown.count("OSError: set-up failed") == 1
    assert shown.count("OSError: clean-up failed") == 2
    assert text.count("<pre>") == 4
    slowest = text[text.index("Slowest tests"):]
    assert slowest.count("::test_body_and_clean_up") == 1
    assert slowest.index("test_between") > max(slowest.index("test_body_and"), slowest.index("test_set_up_and"))


def test_a_skipped_file_says_why(tmp_path):
    """pytest calls every one of them "collection skipped"."""
    (result,) = script.read(run(tmp_path, "import pytest; pytest.skip('no Spark, it\\'s off', allow_module_level=True)"))
    assert result.outcome == "skipped" and result.problems[0].message == "no Spark, it's off"
    assert script.skip_reason("collection skipped", "another form") == "another form"


def test_names_are_not_markdown():
    """No sign that Markdown could use is left, and a reader sees the name as it is."""
    name = "test_a[`b` *c* _d_ [e](https://example.invalid) ![f](g) www.example.invalid <b> ~~h~~ \\ |]"
    written = script.cell(name)
    assert html.unescape(written) == f"<code>{name}</code>"
    assert not set("`*_[]()!~\\|.:") & set(written)


def test_the_whole_summary_has_a_limit():
    """Long names and reasons are cut, and what doesn't fit is left out as a whole, with a note."""
    long = [script.Result(f"f{i}.py", "é[" * 30_000, 1, (script.Problem(outcome, "ж|" * 10**6, "<" * 10**5),))
            for i in range(30) for outcome in ("failed", "skipped")]
    text = script.summary("examples", long)
    assert len(text.encode()) < 2**20 and "left out" not in text
    many = [script.Result(f"f{i}.py", "a", 1, (script.Problem("skipped", f"{i} " + "|" * 300, ""),)) for i in range(3000)]
    text = script.summary("examples", many)
    assert len(text.encode()) < 2**20 and "left out" in text and "Skipped: 3000" not in text and "Time per file" in text
    assert text.count("<details>") == text.count("</details>")


def test_many_long_failures():
    """The end of a long text is kept, and not all failures are shown."""
    result = script.Result("tests/test_a.py", "test_b", 1, (script.Problem("failed", "m" * 10**6, "<" * 10**6 + "the error"),))
    text = script.summary("examples", [result] * 500)
    assert len(text.encode()) < 2**20 and "the error</pre>" in text and "And 480 more" in text


def test_no_results(tmp_path, capsys):
    """pytest was killed: there is no file, or half of one."""
    (tmp_path / "half.xml").write_text("<testsuites><testsuite>")
    for name in ("missing.xml", "half.xml"):
        assert script.main([str(tmp_path / name)]) == 0
        assert "pytest didn't finish" in capsys.readouterr().out


def test_durations():
    """Never 60.0 s, or 60 seconds after the minutes."""
    assert [script.duration(s) for s in (0, 59.94, 59.96, 119.7, 245)] == ["0.0 s", "59.9 s", "1 min 00 s", "2 min 00 s", "4 min 05 s"]
