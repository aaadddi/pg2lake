"""verify must fail for a copy that is wrong in any single row, and say which row.

The source is a DuckDB file attached as `src`, standing in for a database that can't run our SQL
(like MySQL), so no server is needed. Wrong copies are written over good ones with the same writer.
"""

from types import SimpleNamespace

import duckdb
import pytest

from pg2lake import sources
from pg2lake.connection.config import Settings
from pg2lake.copies import formats, tableformats
from pg2lake.copies.export import export_table
from pg2lake.doctor import maintenance
from pg2lake.query import runner
from pg2lake.query.compare import compare, verify_sql
from pg2lake.query.engines import DuckDBEngine

ROWS = """SELECT range::INTEGER AS id, (range * 10)::DECIMAL(12, 2) AS amt, 'name' || (range % 90 + 10) AS name,
    DATE '2024-01-01' + (range % 300)::INTEGER AS day, range::SMALLINT AS small, range / 7 AS ratio,
    TIMESTAMP '2024-01-01' + range * INTERVAL 1 MINUTE AS ts, TIMESTAMPTZ '2024-01-01 00:00+00' + range * INTERVAL 1 HOUR AS tz,
    CASE WHEN range % 5 > 0 THEN ['a', 'b' || range] END AS tags, ('00000000-0000-0000-0000-' || lpad(range::VARCHAR, 12, '0'))::UUID AS uid,
    range % 3 = 0 AS ok, encode('x' || range) AS raw FROM range(1000)"""

# Each keeps every per-column total the same, so only a row-level check can see it.
SAME_TOTALS = {
    "amounts swapped between two rows": "* REPLACE (CASE id WHEN 1 THEN 20 WHEN 2 THEN 10 ELSE amt END::DECIMAL(12, 2) AS amt)",
    "text of the same length": "* REPLACE (CASE WHEN id = 7 THEN 'nameXX' ELSE name END AS name)",
    "date moved between min and max": "* REPLACE (CASE WHEN id = 9 THEN DATE '2024-03-03' ELSE day END AS day)",
    "NULL moved to another row": "* REPLACE (CASE id WHEN 5 THEN '[\"a\",\"b6\"]' WHEN 6 THEN NULL ELSE tags END AS tags)",
    "another uuid": "* REPLACE (CASE WHEN id = 3 THEN 'ffffffff-0000-0000-0000-000000000000' ELSE uid END AS uid)",
}


@pytest.fixture
def lake(tmp_path, monkeypatch):
    db = tmp_path / "src.duckdb"
    con = duckdb.connect(str(db))
    con.execute(f"SET TimeZone = 'UTC'; CREATE SCHEMA s; CREATE TABLE s.t AS {ROWS}; CREATE TABLE s.empty_t AS FROM s.t LIMIT 0")
    con.close()

    def columns(settings, table):
        with duckdb.connect(str(db), read_only=True) as c:
            return [(r[0], r[1]) for r in c.execute(f"DESCRIBE s.{table}").fetchall()]

    monkeypatch.setitem(sources.SOURCES, "fake", SimpleNamespace(
        LABEL="Fake", identity=lambda dsn, schema: ("h", "1", "db"), redact=lambda text, dsn: text, columns=columns,
        table_stats=lambda s, t: {"rows_estimate": 1, "total_bytes": 1, "table_bytes": 1, "index_bytes": 0},
        attach=lambda c, s, read_only=True: c.execute(f"ATTACH '{db}' AS src (READ_ONLY)")))
    monkeypatch.setitem(sources.LABELS, "fake", "Fake")
    return Settings(dsn="", schema="s", home=tmp_path, out_dir=tmp_path / "out", warehouse=tmp_path / "wh",
                    namespace="s", kind="fake")


def _verify(s, table="t"):
    eng = {"duckdb": DuckDBEngine(s)}
    try:
        return {r.key: (r.ok, r.detail) for r in runner.verify_all(s, eng, table, runner.all_keys(eng, table))}
    finally:
        eng["duckdb"].close()


def _overwrite(s, select, fmt="parquet", source="FROM good"):
    """Replace the copy with `select` over the good one."""
    dest = formats.location(s.out_dir, fmt, "t")
    con = duckdb.connect()
    con.execute(f"SET TimeZone = 'UTC'; CREATE TABLE good AS FROM {formats.duckdb_source(con, fmt, dest, 'good_src')}")
    formats.write(con, f"SELECT {select} {source}", fmt, dest, 1024**3)
    return con


@pytest.mark.parametrize("table", ["t", "empty_t"])
def test_good_copies_pass_in_every_format(lake, table):
    for f in formats.FORMATS:
        export_table(lake, table, f, partition_by="day" if f == "parquet" and table == "t" else None, sort_by=["name"])
    for tf in ("iceberg", "delta"):
        tableformats.register(lake, table, tf)
    res = _verify(lake, table)
    assert set(res) == {*formats.FORMATS, "iceberg", "delta"}
    assert {k: m for k, (ok, m) in res.items() if not ok} == {}
    assert all(f"{0 if table == 'empty_t' else '1,000'} rows identical in all 12 columns" in m for _, m in res.values())


@pytest.mark.parametrize("change", SAME_TOTALS, ids=list(SAME_TOTALS))
def test_wrong_rows_with_the_same_totals_fail(lake, change):
    export_table(lake, "t")
    con = _overwrite(lake, SAME_TOTALS[change])
    cols = [("id", "integer"), ("amt", "numeric"), ("name", "text"), ("day", "date"), ("tags", "json"), ("uid", "uuid")]
    bad = f"read_parquet({formats.parquet_files(formats.location(lake.out_dir, 'parquet', 't'))!r})"
    totals = [con.execute(verify_sql(cols, src)).fetchall() for src in ("good", bad)]
    assert totals[0] == totals[1]                                # the old check saw no difference
    ok, msg = _verify(lake)["parquet"]
    n = 2 if change.startswith(("amounts", "NULL")) else 1
    assert not ok and f"{n} source rows are not in the copy, {n} copy rows are not in the source" in msg


@pytest.mark.parametrize("select, expected", [
    ("* FROM good WHERE id <> 4 UNION ALL SELECT *", "1,000 rows in the source, 1,999 in the copy"),
    ("* EXCLUDE (ok)", "Different columns"),
    ("* REPLACE (amt::DOUBLE AS amt)", "Column 'amt' is DOUBLE in the copy, expected DECIMAL(12,2)"),
])
def test_wrong_shape_fails(lake, select, expected):
    export_table(lake, "t")
    _overwrite(lake, select)
    ok, msg = _verify(lake)["parquet"]
    assert not ok and expected in msg


def test_one_row_lost_and_another_duplicated(lake):
    export_table(lake, "t")
    _overwrite(lake, "* FROM good WHERE id <> 4 UNION ALL SELECT * FROM (FROM good WHERE id = 5)", source="")
    ok, msg = _verify(lake)["parquet"]
    assert not ok and "1 source rows are not in the copy, 1 copy rows are not in the source" in msg
    assert "First in the source: (4, " in msg and "First in the copy: (5, " in msg


def test_unreadable_source_is_reported_not_raised(lake, monkeypatch):
    export_table(lake, "t")

    def down(*a, **k):
        raise ConnectionError("server is down")
    monkeypatch.setattr(sources.SOURCES["fake"], "attach", down)
    ok, msg = _verify(lake)["parquet"]
    assert not ok and "can't read t from Fake" in msg and "server is down" in msg


def test_doctor_proof_sees_swapped_values(lake):
    """The before/after fingerprint of `doctor --apply`, with a column name that needs quoting."""
    con = duckdb.connect()
    con.execute("CREATE TABLE a AS SELECT * FROM (VALUES (1, 10), (2, 20)) v(id, \"unit price\")")
    con.execute("CREATE TABLE b AS SELECT * FROM (VALUES (1, 20), (2, 10)) v(id, \"unit price\")")
    schema = con.sql("FROM a").to_arrow_table().schema

    def fp(t):
        cur = con.execute(maintenance._fingerprint_sql(schema, t))
        return maintenance.RunResult("x", columns=[d[0] for d in cur.description], rows=cur.fetchall())
    assert compare(fp("a"), fp("a"))[0]
    ok, msg = compare(fp("a"), fp("b"))
    assert not ok and "all_rows" in msg
