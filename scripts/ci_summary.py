#!/usr/bin/env python3
"""The results of a test run as Markdown, for the page of a run on GitHub.

    uv run pytest -o junit_family=xunit1 --junitxml=test-results.xml
    uv run python scripts/ci_summary.py test-results.xml --title "my tests"

.github/workflows/tests.yml adds the output to $GITHUB_STEP_SUMMARY. The file must be of the family xunit1, because only
that one says in which file a test is.
"""

import argparse
import html
import re
import sys
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path

SLOWEST = 20                    # how many of the slowest tests to list
FAILURES = 20                   # how many failures to show in full: GitHub refuses a summary above 1 MiB
FAILURE_CHARACTERS = 6000       # the end of a failure's text is kept, because the error itself is there


@dataclass(frozen=True)
class Result:
    """One test: `outcome` is passed, failed, error (outside the test itself, e.g. in a fixture) or skipped."""

    file: str
    name: str
    seconds: float              # with its fixtures
    outcome: str
    message: str = ""
    text: str = ""


def read(path: Path) -> list[Result]:
    """The results in a JUnit file."""
    results = []
    for case in ET.parse(path).iter("testcase"):
        outcome, message, text = "passed", "", ""
        for tag, name in (("skipped", "skipped"), ("error", "error"), ("failure", "failed")):       # the worst one last
            if (found := case.find(tag)) is not None:
                outcome, message, text = name, found.get("message", ""), found.text or ""
        file = case.get("file") or case.get("classname") or case.get("name", "")     # a file that can't be imported has no test
        results.append(Result(file, case.get("name", ""), float(case.get("time", 0)), outcome, message, text))
    return results


def duration(seconds: float) -> str:
    """12.3 s, or 4 min 05 s."""
    if round(seconds, 1) < 60:
        return f"{seconds:.1f} s"
    minutes, rest = divmod(round(seconds), 60)
    return f"{minutes} min {rest:02d} s"


def cell(text: str) -> str:
    """Text that can't break the table it is in, or be read as Markdown or HTML."""
    return f"<code>{html.escape(' '.join(text.split())).replace('|', '&#124;')}</code>"


def details(title: str, lines: list[str]) -> list[str]:
    """A part that is closed until someone clicks on it."""
    return [f"<details><summary>{title}</summary>", "", *lines, "", "</details>", ""]


def failure(result: Result) -> list[str]:
    """One failure: its message, and what pytest said about it."""
    text = result.text.strip() or result.message
    if len(text) > FAILURE_CHARACTERS:
        text = "(the beginning is in the log)\n..." + text[-FAILURE_CHARACTERS:]
    first = next(iter(result.message.splitlines()), "")[:300]
    # An empty line would end the HTML block, and the rest would be read as Markdown.
    body = re.sub(r"\n(?=\s*\n)", "\n&#8203;", html.escape(text))
    return [f"- {cell(f'{result.file}::{result.name}')} {result.outcome}: {cell(first)}", "",
            f"<details><summary>Show</summary><pre>{body}</pre></details>", ""]


def summary(title: str, results: list[Result]) -> str:
    """The whole text: numbers first, then failures, then where the time went."""
    count = Counter(r.outcome for r in results)
    lines = [f"### {title}", "", "| Passed | Failed | Errors | Skipped | Time in tests |", "|---|---|---|---|---|",
             f"| {count['passed']} | {count['failed']} | {count['error']} | {count['skipped']} "
             f"| {duration(sum(r.seconds for r in results))} |", ""]

    failures = [r for r in results if r.outcome in ("failed", "error")]
    if failures:
        lines += ["#### Failures", ""]
        for result in failures[:FAILURES]:
            lines += failure(result)
        if len(failures) > FAILURES:
            lines += [f"And {len(failures) - FAILURES} more: see the log.", ""]

    ran = sorted((r for r in results if r.outcome != "skipped"), key=lambda r: -r.seconds)
    if ran:
        lines += details(f"Slowest tests (the first {min(SLOWEST, len(ran))})", [
            "| Time | Test |", "|---|---|",
            *(f"| {duration(r.seconds)} | {cell(f'{r.file}::{r.name}')} |" for r in ran[:SLOWEST])])
        files: dict[str, list[float]] = defaultdict(list)
        for result in ran:
            files[result.file].append(result.seconds)
        lines += details("Time per file", [
            "| Time | Tests | File |", "|---|---|---|",
            *(f"| {duration(sum(times))} | {len(times)} | {cell(file)} |"
              for file, times in sorted(files.items(), key=lambda item: -sum(item[1])))])

    reasons = Counter(r.message for r in results if r.outcome == "skipped")
    if reasons:
        lines += details(f"Skipped: {count['skipped']}", [
            "| Tests | Reason |", "|---|---|", *(f"| {n} | {cell(reason)} |" for reason, n in reasons.most_common())])
    return "\n".join(lines) + "\n"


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
