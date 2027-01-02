#!/usr/bin/env python3
"""The results of a test run as Markdown, for the page of a run on GitHub.

    uv run pytest -o junit_family=xunit1 --junitxml=test-results.xml
    uv run python scripts/ci_summary.py test-results.xml --title "my tests"

.github/workflows/tests.yml adds the output to $GITHUB_STEP_SUMMARY. The file must be of the family xunit1, because only
that one says in which file a test is.
"""

import argparse
import ast
import html
import re
import sys
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path

SLOWEST = 20                    # how many of the slowest tests to list
FAILURES = 20                   # how many failures to show in full
FAILURE_CHARACTERS = 6000       # the end of a failure's text is kept, because the error itself is there
CELL_CHARACTERS = 300           # of a test's name or a message in a table
LIMIT_BYTES = 1_000_000         # GitHub refuses a summary above 1 MiB


@dataclass(frozen=True)
class Problem:
    """One failure, error or skip: a test can have several, for example when it fails and its fixture can't clean up either."""

    outcome: str                # failed, error (outside the test itself, e.g. in a fixture) or skipped
    message: str
    text: str


@dataclass(frozen=True)
class Result:
    """One test, with everything that went wrong in it."""

    file: str
    name: str
    seconds: float              # with its fixtures
    problems: tuple[Problem, ...] = ()

    @property
    def outcome(self) -> str:
        """The worst of its problems, or passed."""
        found = {p.outcome for p in self.problems}
        return next((outcome for outcome in ("failed", "error", "skipped") if outcome in found), "passed")


def skip_reason(message: str, text: str) -> str:
    """Why a test was skipped. For a whole file, pytest puts that only in the text, as "('path', line, 'Skipped: reason')"."""
    if message != "collection skipped":
        return message
    try:
        return str(ast.literal_eval(text)[2]).removeprefix("Skipped: ")
    except (ValueError, SyntaxError, IndexError, TypeError):
        return text.strip() or message


def read(path: Path) -> list[Result]:
    """The results in a JUnit file. pytest writes a test twice if both the test and its clean-up failed: here it is one."""
    results: dict[tuple, Result] = {}
    for case in ET.parse(path).iter("testcase"):
        problems = []
        for element in case:
            outcome = {"failure": "failed", "error": "error", "skipped": "skipped"}.get(element.tag)
            if outcome:
                message, text = element.get("message", ""), element.text or ""
                problems.append(Problem(outcome, skip_reason(message, text) if outcome == "skipped" else message, text))
        name, group = case.get("name", ""), case.get("classname", "")
        file, seconds = case.get("file") or group or name, float(case.get("time", 0))    # a file that can't be imported has no test
        before = results.get((file, group, name), Result(file, name, 0))
        results[file, group, name] = Result(file, name, before.seconds + seconds, before.problems + tuple(problems))
    return list(results.values())


def duration(seconds: float) -> str:
    """12.3 s, or 4 min 05 s."""
    if round(seconds, 1) < 60:
        return f"{seconds:.1f} s"
    minutes, rest = divmod(round(seconds), 60)
    return f"{minutes} min {rest:02d} s"


def cell(text: str) -> str:
    """Text that can't break the table it is in, or be read as Markdown or HTML: every sign that could mean something is
    written as its number."""
    text = " ".join(text.split())
    if len(text) > CELL_CHARACTERS:
        text = text[:CELL_CHARACTERS] + "..."
    return "<code>" + re.sub(r"[^\w\s/-]|_", lambda sign: f"&#{ord(sign[0])};", text) + "</code>"


def details(title: str, lines: list[str]) -> list[str]:
    """A part that is closed until someone clicks on it."""
    return [f"<details><summary>{title}</summary>", "", *lines, "", "</details>", ""]


def failure(result: Result) -> list[str]:
    """One test that failed: each message, and what pytest said about it."""
    lines = []
    for problem in result.problems:
        if problem.outcome == "skipped":
            continue
        text = problem.text.strip() or problem.message
        if len(text) > FAILURE_CHARACTERS:
            text = "(the beginning is in the log)\n..." + text[-FAILURE_CHARACTERS:]
        first = next(iter(problem.message.splitlines()), "")
        # An empty line would end the HTML block, and the rest would be read as Markdown.
        body = re.sub(r"\n(?=\s*\n)", "\n&#8203;", html.escape(text))
        lines += [f"- {cell(f'{result.file}::{result.name}')} {problem.outcome}: {cell(first)}", "",
                  f"<details><summary>Show</summary><pre>{body}</pre></details>", ""]
    return lines


def within_limit(parts: list[list[str]]) -> str:
    """The parts as one text. A part that doesn't fit is left out as a whole, so that no table or block stays open."""
    kept, size, left_out = [], 0, False
    for part in parts:
        text = "\n".join(part) + "\n"
        if size + len(text.encode()) > LIMIT_BYTES:
            left_out = True
            continue
        kept.append(text)
        size += len(text.encode())
    if left_out:
        kept.append("Some parts are left out, because GitHub limits the size of a summary. The results file of this job, "
                    "under Artifacts, has everything.\n")
    return "".join(kept)


def summary(title: str, results: list[Result]) -> str:
    """The whole text: numbers first, then failures, then where the time went."""
    count = Counter(r.outcome for r in results)
    parts = [[f"### {title}", "", "| Passed | Failed | Errors | Skipped | Time in tests |", "|---|---|---|---|---|",
              f"| {count['passed']} | {count['failed']} | {count['error']} | {count['skipped']} "
              f"| {duration(sum(r.seconds for r in results))} |", ""]]

    failures = [r for r in results if r.outcome in ("failed", "error")]
    if failures:
        parts += [["#### Failures", ""], *(failure(result) for result in failures[:FAILURES])]
        if len(failures) > FAILURES:
            parts.append([f"And {len(failures) - FAILURES} more: see the log.", ""])

    if results:
        # Skipped tests count too: one can be skipped after its fixtures have worked for a while.
        slowest = sorted(results, key=lambda r: -r.seconds)[:SLOWEST]
        parts.append(details(f"Slowest tests (the first {len(slowest)})", [
            "| Time | Test |", "|---|---|",
            *(f"| {duration(r.seconds)} | {cell(f'{r.file}::{r.name}')} |" for r in slowest)]))
        files: dict[str, list[Result]] = defaultdict(list)
        for result in results:
            files[result.file].append(result)
        rows = sorted(((sum(r.seconds for r in tests), sum(r.outcome == "skipped" for r in tests), len(tests), file)
                       for file, tests in files.items()), key=lambda row: -row[0])
        parts.append(details("Time per file", [
            "| Time | Run | Skipped | File |", "|---|---|---|---|",
            *(f"| {duration(seconds)} | {total - skipped} | {skipped} | {cell(file)} |" for seconds, skipped, total, file in rows)]))

    reasons = Counter(r.problems[0].message for r in results if r.outcome == "skipped")
    if reasons:
        parts.append(details(f"Skipped: {count['skipped']}", [
            "| Tests | Reason |", "|---|---|", *(f"| {n} | {cell(reason)} |" for reason, n in reasons.most_common())]))
    return within_limit(parts)


def main(arguments: list[str] | None = None) -> int:
    """Print the summary. No readable file is part of the answer, not an error: the step that ran the tests has failed then."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("file", type=Path)
    parser.add_argument("--title", default="Tests")
    a = parser.parse_args(arguments)
    try:
        results = read(a.file)
    except (OSError, ET.ParseError):
        print(f"### {a.title}\n\nThere are no results: pytest didn't finish. The log shows the last test that did.\n")
        return 0
    print(summary(a.title, results))
    return 0


if __name__ == "__main__":
    sys.exit(main())
