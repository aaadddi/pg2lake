"""Problems someone meets on their first tables: each one must say what is wrong, and leave nothing behind."""

import duckdb
import pytest

from pg2lake.cli import common, main
from pg2lake.connection.config import Settings
from pg2lake.copies import catalog, export, formats, lakehouse, tableformats
from pg2lake.copies.export import PART_COL, source_query


@pytest.fixture
def settings(tmp_path):
    """An empty project folder."""
    return Settings(dsn="", schema="public", home=tmp_path, out_dir=tmp_path / "out", warehouse=tmp_path / "warehouse",
                    namespace="public")


def parquet_copy(s, select, partition_by=None, transform=None):
    """A Parquet copy of a query, as table t. Returns its rows."""
    con = duckdb.connect()
    con.execute(f"CREATE TABLE t AS {select}")
    dest = formats.location(s.out_dir, "parquet", "t")
    rows = formats.write(con, source_query("t", partition_by, transform or "month", None), "parquet", dest, 1024**2,
                         partition_col=PART_COL if partition_by else None)
    m = formats.measure("parquet", dest)
    catalog.record(s.warehouse, catalog.Conversion(
        source_table="t", format="parquet", location=str(dest), options={"partition_by": partition_by, "transform": transform},
        rows=rows, data_files=m["data_files"], data_bytes=m["data_bytes"], file_sizes=m["file_sizes"],
        metadata_files=0, metadata_bytes=0, write_seconds=0.0))
    return rows


@pytest.mark.parametrize("transform", ["year", "month", "day", "identity"])
def test_an_empty_partitioned_table(settings, transform):
    """It can be registered and queried, with its own columns only."""
    assert parquet_copy(settings, "SELECT 1 AS id, DATE '2024-01-01' AS day LIMIT 0", "day", transform) == 0
    for table_format in ("iceberg", "delta"):
        tableformats.register(settings, "t", table_format)
    con, targets = lakehouse.connect_all(settings)
    for target in ("parquet", "iceberg", "delta"):
        result = con.execute(f'SELECT * FROM {target}."t"')
        assert [c[0] for c in result.description] == ["id", "day"] and result.fetchall() == [], target


def test_a_failed_registration_leaves_no_table(settings):
    """Such a table had no data, and every later query failed on it."""
    parquet_copy(settings, "SELECT 'infinity'::DATE AS day", "day", "year")
    with pytest.raises(ValueError, match="partitioned by day"):
        tableformats.register(settings, "t", "iceberg")
    assert lakehouse.list_tables(settings) == []
    assert not list(settings.warehouse.rglob("*.metadata.json"))
    parquet_copy(settings, "SELECT DATE '2024-01-01' AS day")
    tableformats.register(settings, "t", "iceberg")
    assert lakehouse.list_tables(settings) == ["t"]


def test_maintenance_without_an_iceberg_table(settings, monkeypatch, capsys):
    """One line that says how to make one, not a traceback."""
    monkeypatch.setattr(common, "make_settings", lambda **_: settings)
    main.main(["maintenance"])
    assert "No Iceberg tables yet" in capsys.readouterr().out
    with pytest.raises(SystemExit) as stop:
        main.main(["maintenance", "nothing"])
    message = capsys.readouterr().err
    assert stop.value.code == 2 and "pg2lake sync nothing" in message and "Traceback" not in message


def test_a_failed_first_conversion_frees_the_folder(settings, monkeypatch):
    """Another database can then use it. A folder that holds copies stays claimed."""
    def fail(*_):
        raise RuntimeError("no connection")

    monkeypatch.setattr(export.sources, "columns", lambda *_: [("id", "integer")])
    monkeypatch.setattr(export, "source_id", lambda _: "first")
    monkeypatch.setattr(export, "connection_id", lambda _: "1")
    monkeypatch.setattr(export, "_convert", fail)
    with pytest.raises(RuntimeError):
        export.export_table(settings, "t")
    assert catalog.claim(settings.warehouse, "second", "2")
    parquet_copy(settings, "SELECT 1 AS id")
    catalog.release(settings.warehouse)
    with pytest.raises(ValueError, match="already holds copies of second"):
        catalog.claim(settings.warehouse, "first", "1")
