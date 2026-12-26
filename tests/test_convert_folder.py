"""Choosing the folder converted copies are written to (needs the Postgres of test_cdc_postgres.py)."""

from pathlib import Path

import pytest
from test_app_cdc import click, live
from test_app_history import go_to, open_page
from test_cdc_postgres import FILL, SIMPLE, src  # noqa: F401  (src is a fixture)

from pg2lake.connection.config import make_settings
from pg2lake.copies import catalog, destination, details, disk_use
from pg2lake.query.engines import open_engines
from pg2lake.query.runner import all_keys, verify_all
from pg2lake.storage import folders


def check_all(settings, *targets):
    """Every engine must return the source's rows for every copy, and these targets must be among them."""
    engines = open_engines(settings, ["duckdb", "clickhouse"])
    keys = all_keys(engines, "t")
    assert set(targets) <= set(engines["duckdb"].targets), engines["duckdb"].problems
    results = verify_all(settings, engines, "t", keys)
    assert results and all(r.ok for r in results), results
    return engines


@live
def test_every_format_works_in_another_folder(src, tmp_path):  # noqa: F811
    folder = (tmp_path / "my läke").resolve()
    src.sql(SIMPLE, FILL)
    s = src.lake.settings
    src.lake.convert("t", "all", folder=str(folder))
    src.lake.register("t")
    formats = ["parquet", "orc", "avro", "vortex", "lance", "arrow"]
    engines = check_all(s, *formats, "iceberg", "delta")
    assert not s.out_dir.exists() or not [p for p in s.out_dir.rglob("*") if p.is_file()]
    listed = {c.format: c for c in details.list_copies(s, "t", engines["duckdb"])}
    assert all(listed[f].ready and listed[f].path.is_relative_to(folder) for f in formats)
    assert all(details.download(engines["duckdb"], c) for c in listed.values())
    assert {r["format"] for r in disk_use.report(s, "t")} >= set(formats)

    # Without a choice the copy stays there; a new choice moves it and leaves the old files alone.
    src.sql("DELETE FROM t WHERE id = 1")
    src.lake.convert("t", "parquet")
    assert catalog.current(s.warehouse, "t", "parquet")[0].location == str(folder / "parquet" / "t")
    src.lake.convert("t", "all", folder=str(s.out_dir))
    src.lake.register("t")
    assert (folder / "parquet" / "t").exists() and "folder" not in catalog.current(s.warehouse, "t", "orc")[0].options
    check_all(s, *formats, "iceberg", "delta")
    src.lake.convert("t", "parquet", folder=str(folder))                  # and back
    assert catalog.current(s.warehouse, "t", "parquet")[0].rows == 4999


@live
def test_files_of_others_are_never_replaced(src, tmp_path):  # noqa: F811
    src.sql(SIMPLE, FILL)
    precious = tmp_path / "lake" / "parquet" / "t" / "precious.txt"
    precious.parent.mkdir(parents=True)
    precious.write_text("mine")
    with pytest.raises(ValueError, match="already has files"):
        src.lake.convert("t", folder=str(tmp_path / "lake"))
    assert precious.read_text() == "mine"
    s = src.lake.settings
    src.lake.convert("t", "orc", folder=str(tmp_path / "lake"))           # another format's place is free
    with pytest.raises(ValueError, match="managed by pg2lake"):           # inside a copy, which gets replaced
        src.lake.convert("t", folder=str(tmp_path / "lake" / "orc" / "t" / "more"))
    with pytest.raises(ValueError, match="managed by pg2lake"):
        src.lake.convert("t", folder=str(s.warehouse))
    src.cdc.init(["t"], folder=str(tmp_path / "live"))
    with pytest.raises(ValueError, match="managed by pg2lake"):           # replication cleans up in there
        src.lake.convert("t", folder=str(tmp_path / "live" / src.schema / "t" / "data"))
    src.lake.convert("t", folder=str(tmp_path / "live"))                  # side by side is fine
    src.check("t")


def test_looking_creates_nothing(tmp_path):
    settings = make_settings("postgresql://u@localhost:1/db", home=tmp_path / "project")
    assert destination.last_folder(settings) == settings.out_dir
    assert folders.resolve_folder(settings, str(tmp_path / "new"), settings.out_dir) == (tmp_path / "new").resolve()
    with pytest.raises(ValueError, match="can't contain ="):              # engines would read it as a partition
        folders.resolve_folder(settings, str(tmp_path / "a=1"), settings.out_dir)
    assert destination.missing_copies(settings) == {} and not list(tmp_path.iterdir())


@live
def test_convert_page(src, tmp_path):  # noqa: F811
    (tmp_path / "disk").mkdir()
    src.sql(SIMPLE, FILL)
    s = src.lake.settings
    at = open_page(s, "convert")
    field = lambda: next(t for t in at.text_input if t.label == "Folder")                     # noqa: E731
    start = lambda: next(b for b in at.button if b.key == "convert_start")                    # noqa: E731
    assert field().value == str(s.out_dir)
    field().input("lake").run()
    assert "full path" in at.error[0].value and start().disabled
    field().input(str(tmp_path / "disk")).run()
    go_to(at, "storage"), go_to(at, "convert")
    assert field().value == str(tmp_path / "disk") and not at.error       # kept while on another page
    next(m for m in at.multiselect if m.label == "Formats").set_value(["parquet", "orc"]).run()
    start().click().run()
    assert not at.exception and not at.error
    assert {Path(c.location).parent.parent for c in catalog.current(s.warehouse)} == {tmp_path.resolve() / "disk"}
    click(at, "Register as Iceberg")

    # A new session suggests the same folder; while the disk is away, the pages open and say so.
    assert next(t for t in open_page(s, "convert").text_input if t.label == "Folder").value == str((tmp_path / "disk").resolve())
    (tmp_path / "disk").rename(tmp_path / "unplugged")
    at = open_page(s, "convert")
    assert any("Copies of t in" in c.value and "can't be found" in c.value for c in at.caption)
    for path in ("tables", "storage", "doctor", "query", "benchmark"):
        go_to(at, path)
    (tmp_path / "unplugged").rename(tmp_path / "disk")
    assert not any("can't be found" in c.value for c in open_page(s, "convert").caption)
    check_all(s, "parquet", "orc", "iceberg")
