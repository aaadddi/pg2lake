"""Looking at, finding and downloading the copies of a table, and the interface's page for it."""

import io
import zipfile
from dataclasses import replace
from pathlib import Path

import duckdb
import pytest
from streamlit.testing.v1 import AppTest

import pg2lake
from pg2lake import sources
from pg2lake.copies import catalog, details, formats
from pg2lake.query.engines import DuckDBEngine

from lake_fixture import CHECK, build_lake

ALL = ["iceberg", "delta", *formats.FORMATS]


@pytest.fixture
def lake(tmp_path):
    return build_lake(tmp_path / "out", tmp_path / "warehouse")


def _reconvert(settings):
    """As if Parquet had been written again: Iceberg and Delta were made from an older conversion."""
    c, = catalog.current(settings.warehouse, "t", "parquet")
    catalog.record(settings.warehouse, replace(c, id=None))


def test_every_download_holds_the_whole_table(lake, tmp_path):
    settings, answer = lake
    duck = DuckDBEngine(settings)
    found = details.list_copies(settings, "t", duck)
    assert [c.format for c in found] == ALL and all(c.ready and c.path.exists() and c.bytes for c in found)
    for c in found:
        assert details.preview(duck, c).num_rows == 100
        name, data = details.download_name(c), details.download(duck, c)
        dest = tmp_path / "elsewhere" / c.format
        dest.mkdir(parents=True)
        if name.endswith(".zip"):
            zipfile.ZipFile(io.BytesIO(data)).extractall(dest)
            top, = dest.iterdir()
        else:
            (dest / name).write_bytes(data)
            top = dest
        con = duckdb.connect()
        if c.format == "delta":
            con.execute("INSTALL delta; LOAD delta")
            src = f"delta_scan('{top}')"
        else:
            src = formats.duckdb_source(con, "parquet" if c.format == "iceberg" else c.format, top, alias="x")
        con.execute(f"CREATE VIEW t AS SELECT * FROM {src}")
        assert con.sql(CHECK).fetchall()[0] == answer, c.format
    duck.close()


def test_an_outdated_copy_is_listed_but_never_read(lake):
    settings, _ = lake
    _reconvert(settings)
    duck = DuckDBEngine(settings)
    by = {c.format: c for c in details.list_copies(settings, "t", duck)}
    assert [f for f, c in by.items() if not c.ready] == ["iceberg", "delta"]
    assert by["iceberg"].fixable and "re-converted" in by["iceberg"].detail
    for f in ("iceberg", "delta"):               # not quietly answered from another copy
        with pytest.raises(duckdb.CatalogException):
            details.preview(duck, by[f])
    duck.close()


def test_page_explains_and_fixes_an_outdated_copy(lake, monkeypatch, press):
    settings, _ = lake
    _reconvert(settings)
    monkeypatch.setattr(sources, "list_tables", lambda s: ["never_copied", "t"])
    at = AppTest.from_file(str(Path(pg2lake.__file__).parent / "ui" / "app.py"), default_timeout=60)
    at.session_state["settings"] = replace(settings, dsn="host=localhost port=1 connect_timeout=1")
    at.run()
    assert not at.exception and not at.warning and not at.error
    assert not at.dataframe                       # the Overview has no list of tables
    at._page_hash = next(h for h, p in at._registered_pages.items() if p.get("url_pathname") == "tables")
    at.run()
    assert not at.exception and at.title[0].value == "Tables"
    status = at.dataframe[0].value.set_index("table")["status"]
    assert status["never_copied"] == "—" and "Iceberg (Parquet) needs an update" in status["t"]
    press(at, 1)                                  # the source is away, the copies still work
    assert at.error and "Copies" in [s.value for s in at.subheader]
    listed = at.dataframe[0].value
    row = {copy: i for i, copy in enumerate(listed["copy"])}
    assert listed["status"][row["Iceberg (Parquet)"]] == "needs an update" and listed["status"][row["Parquet"]] == "ready"
    press(at, row["Parquet"])
    assert at.code[0].value == catalog.current(settings.warehouse, "t", "parquet")[0].location
    at.toggle[0].set_value(True).run()
    assert len(at.dataframe[0].value) == 100

    next(b for b in at.button if b.label == "Back to t").click().run()
    press(at, row["Iceberg (Parquet)"])
    assert "needs an update" in at.markdown[0].value
    next(b for b in at.button if b.label == "Update Iceberg (Parquet)").click()
    at.run()
    assert not at.exception and not at.error
    assert at.subheader[0].value == "Iceberg (Parquet)"
    at.toggle[0].set_value(True).run()
    assert len(at.dataframe[0].value) == 100
    assert not any(b.label.startswith("Update") for b in at.button)

    next(b for b in at.button if b.label == "Back to t").click().run()
    next(b for b in at.button if b.label == "All tables").click().run()
    press(at, 0)
    assert "no copies yet" in at.caption[-1].value and any(b.label == "Make a copy" for b in at.button)
