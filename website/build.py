# /// script
# requires-python = ">=3.12"
# dependencies = ["markdown==3.8"]
# ///
"""Build the pg2lake website into website/_site.

    uv run website/build.py

The homepage is home.html and the documentation is docs/*.md. Both are placed inside layout.html, so the
header and footer exist once. The build stops with an error if a page links to something that isn't there.
"""

import html
import re
import shutil
import sys
from dataclasses import dataclass
from pathlib import Path
from string import Template

import markdown

HERE = Path(__file__).parent
OUT = HERE / "_site"

# The order of the documentation menu: group title -> page names (docs/<name>.md).
MENU = {
    "Introduction": ["index", "get-started"],
    "Connect": ["amazon-rds"],
    "Guides": ["copy-tables", "check-copies", "keep-up-to-date", "maintenance", "compare"],
    "Reference": ["commands", "python", "interface", "safety-and-limits"],
}

# Pages that got another name: old name -> new name. The old address sends the reader on.
RENAMED = {"doctor": "maintenance"}


@dataclass
class Page:
    """One documentation page, read from Markdown."""

    name: str
    title: str
    summary: str
    body: str        # HTML
    contents: list   # headings, as python-markdown's toc_tokens

    @property
    def file(self) -> str:
        """The page's file name in docs/."""
        return f"{self.name}.html"


def read_page(name: str) -> Page:
    """Read docs/<name>.md: "title:" and "summary:" lines, a blank line, then Markdown."""
    head, _, text = (HERE / "docs" / f"{name}.md").read_text().partition("\n\n")
    meta = dict(line.split(": ", 1) for line in head.splitlines())
    md = markdown.Markdown(extensions=["tables", "fenced_code", "toc", "sane_lists"])
    body = md.convert(text)
    # Wide tables scroll inside their own box, so the page itself never does.
    body = body.replace("<table>", '<div class="table" tabindex="0"><table>').replace("</table>", "</table></div>")
    return Page(name, meta["title"], meta["summary"], body, md.toc_tokens)


def menu_html(pages: dict[str, Page], current: str) -> str:
    """The documentation menu, with the current page marked."""
    parts = []
    for group, names in MENU.items():
        links = "".join(
            f'<li><a href="{pages[n].file}"{" aria-current=\"page\"" if n == current else ""}>{html.escape(pages[n].title)}</a></li>'
            for n in names)
        parts.append(f"<p>{group}</p><ul>{links}</ul>")
    return "".join(parts)


def contents_html(page: Page) -> str:
    """Links to the page's own sections; nothing for a page with fewer than two."""
    if len(page.contents) < 2:
        return ""
    links = "".join(f'<li><a href="#{h["id"]}">{h["name"]}</a></li>' for h in page.contents)
    return f'<nav class="contents" aria-label="On this page"><p>On this page</p><ul>{links}</ul></nav>'


def neighbours_html(pages: dict[str, Page], current: str) -> str:
    """Links to the previous and next page, in menu order."""
    order = [n for names in MENU.values() for n in names]
    i = order.index(current)
    before = f'<a href="{pages[order[i - 1]].file}">← {pages[order[i - 1]].title}</a>' if i else "<span></span>"
    after = f'<a href="{pages[order[i + 1]].file}">{pages[order[i + 1]].title} →</a>' if i + 1 < len(order) else ""
    return f'<nav class="neighbours" aria-label="Previous and next page">{before}{after}</nav>'


def docs_html(pages: dict[str, Page], page: Page) -> str:
    """A documentation page's content: menu, text, and links to its sections."""
    menu = menu_html(pages, page.name)
    return (f'<div class="docs"><nav class="menu" aria-label="Documentation">{menu}</nav>'
            f'<details class="menu-small"><summary>Documentation menu</summary>{menu}</details>'
            f'<main id="main" class="prose"><h1>{html.escape(page.title)}</h1><p>{html.escape(page.summary)}</p>'
            f"{page.body}{neighbours_html(pages, page.name)}</main>{contents_html(page)}</div>")


def write(path: Path, title: str, description: str, content: str, root: str,
          extra_styles: str = "") -> None:
    """Put content into the shared layout. `root` is the way back to the homepage's folder."""
    layout = Template((HERE / "layout.html").read_text())
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(layout.substitute(title=html.escape(title), description=html.escape(description),
                                      content=content, root=root, extra_styles=extra_styles))


def write_renamed(pages: dict[str, Page]) -> None:
    """A page at each old address that opens the new one, for links and bookmarks made before the change."""
    for old, new in RENAMED.items():
        title, file = html.escape(pages[new].title), pages[new].file
        (OUT / "docs" / f"{old}.html").write_text(
            f'<!doctype html>\n<html lang="en">\n<meta charset="utf-8">\n<title>{title} · pg2lake</title>\n'
            f'<meta http-equiv="refresh" content="0; url={file}">\n<link rel="canonical" href="{file}">\n'
            f'<p>This page is now <a href="{file}">{title}</a>.</p>\n</html>\n')


def broken_links() -> list[str]:
    """Every link, image or #section in the built site that leads nowhere."""
    ids = {p: set(re.findall(r'\bid="([^"]+)"', p.read_text())) for p in OUT.rglob("*.html")}
    problems = []
    for page in ids:
        for link in re.findall(r'\b(?:href|src)="([^"]+)"', page.read_text()):
            if re.match(r"[a-z]+:", link):
                continue
            target, _, anchor = link.partition("#")
            path = (page.parent / target).resolve() if target else page.resolve()
            path = path / "index.html" if path.is_dir() else path
            if not path.is_file():
                problems.append(f"{page.relative_to(OUT)}: {link} doesn't exist")
            elif anchor and anchor not in ids.get(OUT.resolve() / path.relative_to(OUT.resolve()), ids.get(path, set())):
                problems.append(f"{page.relative_to(OUT)}: {link} has no such section")
    return problems


def main() -> None:
    """Build every page, copy the assets, and check the links."""
    shutil.rmtree(OUT, ignore_errors=True)
    shutil.copytree(HERE / "assets", OUT / "assets")
    write(OUT / "index.html", "pg2lake: copy your database into a data lake",
          "Turn Postgres and MySQL tables into open files like Iceberg and Parquet, with every row checked against your database.",
          (HERE / "home.html").read_text(), root="",
          extra_styles='<link rel="stylesheet" href="assets/home.css">\n')
    names = [n for group in MENU.values() for n in group]
    unlisted = {p.stem for p in (HERE / "docs").glob("*.md")} - set(names)
    if unlisted:
        sys.exit(f"Not in the menu (MENU in build.py): {', '.join(sorted(unlisted))}")
    pages = {n: read_page(n) for n in names}
    for page in pages.values():
        write(OUT / "docs" / page.file, f"{page.title} · pg2lake", page.summary, docs_html(pages, page), root="../")
    write_renamed(pages)
    if problems := broken_links():
        sys.exit("Broken links:\n  " + "\n  ".join(problems))
    print(f"Built {len(pages) + 1} pages in {OUT}")


if __name__ == "__main__":
    main()
