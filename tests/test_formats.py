"""Every file format round-trips exactly through DuckDB, with types preserved.

No Postgres needed: the source is a DuckDB table with the column types Postgres tables
produce (integers, decimals, dates, timestamps with and without zone, text with NULLs
and non-ASCII, booleans, floats).
"""

import re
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

    src = formats.duckdb_source(con, fmt, dest, alias=f"__{fmt}")
    src_types = con.execute("DESCRIBE src").fetchall()
    got_types = con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()
    changes = formats.TYPE_CHANGES.get(fmt, {})
    expected = [(c, changes.get(t, t)) for c, t, *_ in src_types]
    assert [(c, t) for c, t, *_ in got_types] == expected  # only the documented type changes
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
    if fmt == "lance":
        assert small_m["metadata_files"] > 0      # _versions/, _transactions/
    else:
        assert small_m["metadata_files"] == 0     # plain files: everything is data


def test_partitioned_parquet(con, tmp_path):
    q = source_query("src", "day", "year", sort_by=["id"])
    dest = tmp_path / "p"
    formats.write(con, q, "parquet", dest, target_bytes=1024**3, partition_col="__pg2lake_part")
    years = sorted(p.name for p in dest.iterdir())
    assert years[0] == "__pg2lake_part=1992" and len(years) == 7   # 2500 days from 1992-01-01
    src = formats.duckdb_source(con, "parquet", dest, alias="p")
    assert _diff_rows(con, src) == 0   # helper column isn't written into the files


def test_partitioning_rejected_for_other_formats(con, tmp_path):
    with pytest.raises(ValueError, match="only supported for parquet"):
        formats.write(con, "SELECT * FROM src", "orc", tmp_path / "x", 1024, partition_col="day")


@pytest.mark.parametrize("fmt", list(formats.FORMATS))
def test_any_column_name_survives(con, tmp_path, fmt):
    # Known limits (K34): characters Lance can't have in a name, and those DuckDB's Vortex writer changes.
    names = [n for n in ODD_NAMES if not set({"lance": '."', "vortex": '"\\'}.get(fmt, "")) & set(n)]
    src = formats.duckdb_source(con, fmt, write_odd_names(con, tmp_path, fmt, names), alias="__odd")
    res = con.execute(f"SELECT * FROM {src}")
    assert [d[0] for d in res.description] == names and res.fetchall() == [tuple(range(len(names)))]


def test_avro_file_names():
    names = formats.avro_safe_names(ODD_NAMES)
    assert [names[i] for i in (0, 2, 4, 9)] == ["id", "a_b", "A_b_", "select"]          # valid ones stay as they are
    assert all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", n) for n in names)
    assert len({n.lower() for n in names}) == len(names)                                # DuckDB ignores case


def test_avro_files_open_in_other_tools(con, tmp_path):
    fastavro = pytest.importorskip("fastavro")
    path = next(write_odd_names(con, tmp_path, "avro").glob("*.avro"))
    with open(path, "rb") as f:
        reader = fastavro.reader(f)
        assert [x["pg2lake_name"] for x in reader.writer_schema["fields"] if "pg2lake_name" in x] == \
            [n for n in ODD_NAMES if not re.fullmatch(r"[A-Za-z_]\w*", n, re.ASCII)]
        assert list(next(reader).values()) == list(range(len(ODD_NAMES)))


def test_avro_schema_mapping():
    import pyarrow as pa

    s = formats.avro_schema(pa.schema([("d", pa.decimal128(15, 2)), ("t", pa.timestamp("us", tz="UTC"))]))
    assert s["fields"][0]["type"][1] == {"type": "bytes", "logicalType": "decimal", "precision": 15, "scale": 2}
    assert s["fields"][1]["type"][1]["logicalType"] == "timestamp-micros"
    with pytest.raises(ValueError, match="No Avro mapping"):
        formats.avro_schema(pa.schema([("l", pa.list_(pa.int32()))]))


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
    first = catalog.current(s.warehouse, "src", "orc")[0]
    catalog.record(s.warehouse, catalog.Conversion(**{**first.__dict__, "id": None, "write_seconds": 9.0}))
    assert catalog.current(s.warehouse, "src", "orc")[0].write_seconds == 9.0
    assert len(catalog.history(s.warehouse, "src")) == len(formats.FORMATS) + 1

    lake, targets = lakehouse.connect_all(s)
    assert sorted(targets) == sorted(formats.FORMATS)
    lake.execute("CREATE TABLE main.src AS SELECT * FROM range(0)")  # decoy: search_path must win
    for fmt in formats.FORMATS:
        lake.execute(f"SET search_path = '{fmt}'")
        assert lake.execute("SELECT count(*), sum(id) FROM src").fetchone() == (ROWS, ROWS * (ROWS - 1) // 2)

    # Datasets whose files are gone drop out of `current`.
    import shutil
    shutil.rmtree(formats.location(s.out_dir, "avro", "src"))
    assert "avro" not in {c.format for c in catalog.current(s.warehouse)}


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
    """DuckDB's Vortex reader remembers a file by its path, and couldn't read another one in its place."""
    dest = formats.location(tmp_path, fmt, "t")
    for rows in (60_000, 59_000, 61_000):
        con = duckdb.connect()
        formats.write(con, f"SELECT range::INTEGER AS id, 'row ' || (range * 7919 % {rows}) AS v FROM range({rows})", fmt, dest, 1 << 20)
        found = con.sql(f"SELECT count(*), max(id) FROM {formats.duckdb_source(con, fmt, dest, 'copy')}").fetchall()
        con.close()
        assert found == [(rows, rows - 1)]
