"""Parquet round-trips exactly through DuckDB, with types preserved.

No Postgres needed: the source is a DuckDB table with the column types Postgres tables
produce (integers, decimals, dates, timestamps with and without zone, text with NULLs
and non-ASCII, booleans, floats).
"""

from pathlib import Path

import duckdb
import pytest

from pg2lake.connection.config import Settings
from pg2lake.copies import catalog, formats, lakehouse
from pg2lake.copies.export import source_query

from lake_fixture import ODD_NAMES, write_odd_names

ROWS = 20_000

SOURCE = f"""
CREATE TABLE src AS
SELECT
    range::BIGINT                                              AS id,
    (range % 1000)::SMALLINT                                   AS small,
    CASE WHEN range % 7 = 0 THEN NULL ELSE range::INTEGER END  AS maybe_int,
    (range * 1.25)::DECIMAL(15, 2)                             AS price,
    (range / 3.0)::DOUBLE                                      AS ratio,
    DATE '1992-01-01' + (range % 2500)::INTEGER                AS day,
    TIMESTAMP '2020-01-01 00:00:00' + INTERVAL (range) SECOND  AS ts,
    TIMESTAMPTZ '2020-01-01 00:00:00+00' + INTERVAL (range) MINUTE AS tstz,
    CASE WHEN range % 11 = 0 THEN NULL ELSE 'row ' || range || ' é→✓' END AS txt,
    range % 2 = 0                                              AS flag
FROM range({ROWS})
"""


@pytest.fixture
def con():
    c = duckdb.connect()
    c.execute("SET TimeZone = 'UTC'")
    c.execute(SOURCE)
    return c


def _diff_rows(con, src: str) -> int:
    return con.execute(
        f"SELECT count(*) FROM ((SELECT * FROM src EXCEPT ALL SELECT * FROM {src}) "
        f"UNION ALL (SELECT * FROM {src} EXCEPT ALL SELECT * FROM src))"
    ).fetchone()[0]


@pytest.mark.parametrize("fmt", list(formats.FORMATS))
def test_round_trip_exact(con, tmp_path, fmt):
    dest = formats.location(tmp_path, fmt, "src")
    rows = formats.write(con, "SELECT * FROM src", fmt, dest, target_bytes=64 * 1024)
    assert rows == ROWS

    src = formats.duckdb_source(dest)
    src_types = con.execute("DESCRIBE src").fetchall()
    got_types = con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()
    assert [(c, t) for c, t, *_ in got_types] == [(c, t) for c, t, *_ in src_types]
    assert con.execute(f"SELECT count(*) FROM {src}").fetchone()[0] == ROWS
    assert _diff_rows(con, src) == 0


@pytest.mark.parametrize("fmt", list(formats.FORMATS))
def test_target_size_rolls_files_and_measure(con, tmp_path, fmt):
    # Files roll between batches / row groups (~120-130k rows), so this needs a few of those.
    con.execute("CREATE TABLE big AS SELECT range AS id, md5(range::VARCHAR) AS h FROM range(400000)")
    q = "SELECT * FROM big"
    dest = formats.location(tmp_path, fmt, "src")
    formats.write(con, q, fmt, dest, target_bytes=64 * 1024)
    big = formats.location(tmp_path / "big", fmt, "src")
    formats.write(con, q, fmt, big, target_bytes=1024**3)
    small_m, big_m = formats.measure(fmt, dest), formats.measure(fmt, big)

    assert big_m["data_files"] == 1
    assert small_m["data_files"] > 1, "a small target should split the table into several files"
    assert small_m["data_bytes"] == sum(small_m["file_sizes"])
    assert small_m["metadata_files"] == 0     # everything is data


def test_partitioned_parquet(con, tmp_path):
    q = source_query("src", "day", "year", sort_by=["id"])
    dest = tmp_path / "p"
    formats.write(con, q, "parquet", dest, target_bytes=1024**3, partition_col="__pg2lake_part")
    years = sorted(p.name for p in dest.iterdir())
    assert years[0] == "__pg2lake_part=1992" and len(years) == 7   # 2500 days from 1992-01-01
    src = formats.duckdb_source(dest)
    assert _diff_rows(con, src) == 0   # helper column isn't written into the files


@pytest.mark.parametrize("fmt", list(formats.FORMATS))
def test_any_column_name_survives(con, tmp_path, fmt):
    src = formats.duckdb_source(write_odd_names(con, tmp_path, fmt))
    res = con.execute(f"SELECT * FROM {src}")
    assert [d[0] for d in res.description] == ODD_NAMES and res.fetchall() == [tuple(range(len(ODD_NAMES)))]


def _settings(tmp_path: Path) -> Settings:
    return Settings(dsn="", schema="public", home=tmp_path, out_dir=tmp_path / "out",
                    warehouse=tmp_path / "warehouse", namespace="public")


def test_catalog_current_and_connect_all(con, tmp_path):
    s = _settings(tmp_path)
    for fmt in formats.FORMATS:
        dest = formats.location(s.out_dir, fmt, "src")
        rows = formats.write(con, "SELECT * FROM src", fmt, dest, target_bytes=1024**3)
        m = formats.measure(fmt, dest)
        catalog.record(s.warehouse, catalog.Conversion(
            source_table="src", format=fmt, location=str(dest), options={}, rows=rows,
            data_files=m["data_files"], data_bytes=m["data_bytes"], file_sizes=m["file_sizes"],
            metadata_files=m["metadata_files"], metadata_bytes=m["metadata_bytes"], write_seconds=0.1))

    # A newer conversion replaces the older one; history keeps both.
    first = catalog.current(s.warehouse, "src", "parquet")[0]
    catalog.record(s.warehouse, catalog.Conversion(**{**first.__dict__, "id": None, "write_seconds": 9.0}))
    assert catalog.current(s.warehouse, "src", "parquet")[0].write_seconds == 9.0
    assert len(catalog.history(s.warehouse, "src")) == len(formats.FORMATS) + 1

    lake, targets = lakehouse.connect_all(s)
    assert sorted(targets) == sorted(formats.FORMATS)
    lake.execute("CREATE TABLE main.src AS SELECT * FROM range(0)")  # decoy: search_path must win
    for fmt in formats.FORMATS:
        lake.execute(f"SET search_path = '{fmt}'")
        assert lake.execute("SELECT count(*), sum(id) FROM src").fetchone() == (ROWS, ROWS * (ROWS - 1) // 2)

    # Datasets whose files are gone drop out of `current`.
    import shutil
    shutil.rmtree(formats.location(s.out_dir, "parquet", "src"))
    assert catalog.current(s.warehouse) == []


def test_failed_write_keeps_previous_copy(con, tmp_path):
    dest = tmp_path / "keep"
    formats.write(con, "SELECT * FROM src", "parquet", dest, target_bytes=1024**3)
    before = sorted(p.name for p in dest.rglob("*"))
    with pytest.raises(duckdb.Error):
        formats.write(con, "SELECT no_such_column FROM src", "parquet", dest, target_bytes=1024**3)
    assert sorted(p.name for p in dest.rglob("*")) == before
    assert [p.name for p in tmp_path.iterdir()] == ["keep"]  # no temporary folder left behind


@pytest.mark.parametrize("fmt", formats.FORMATS)
def test_a_replaced_copy_is_read_anew_in_the_same_process(tmp_path, fmt):
    dest = formats.location(tmp_path, fmt, "t")
    for rows in (60_000, 59_000, 61_000):
        con = duckdb.connect()
        formats.write(con, f"SELECT range::INTEGER AS id, 'row ' || (range * 7919 % {rows}) AS v FROM range({rows})", fmt, dest, 1 << 20)
        found = con.sql(f"SELECT count(*), max(id) FROM {formats.duckdb_source(dest)}").fetchall()
        con.close()
        assert found == [(rows, rows - 1)]
