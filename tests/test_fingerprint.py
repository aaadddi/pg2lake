"""The fingerprint saved with a copy: it must be of exactly the rows written, so that verify can tell a damaged copy from a
source that changed. Calling an intact copy damaged would be the worst mistake here."""

import json
import os
import sqlite3
import threading

import duckdb
import psycopg
import pytest
from test_app_cdc import live
from test_cdc_postgres import FILL, SIMPLE, URL, src  # noqa: F401  (src is a fixture)
from test_checks import verify
from test_verify import _overwrite, lake  # noqa: F401  (lake is a fixture)

import pg2lake
from pg2lake.cli.main import main
from pg2lake.copies import catalog, formats, tableformats
from pg2lake.copies.export import export_table
from pg2lake.doctor import maintenance
from pg2lake.verify import checks, fingerprint
from pg2lake.verify.rowcheck import DIFFERENT, MATCHED, OUTDATED

from s3_server import s3_folder

MYSQL = os.environ.get("PG2LAKE_TEST_MYSQL")
DAMAGE = "* REPLACE (CASE WHEN id = 7 THEN 'nameXX' ELSE name END AS name)"


def change_source(settings, statement):
    with duckdb.connect(str(settings.home / "src.duckdb")) as con:
        con.execute(statement)


def only(results):
    assert len(results) == 1
    return results[0]


@pytest.mark.parametrize("fmt", formats.FORMATS)
@pytest.mark.parametrize("table", ["t", "empty_t"])
def test_it_equals_what_a_reader_of_the_copy_finds(lake, fmt, table):  # noqa: F811
    export_table(lake, table, fmt)
    saved, _ = fingerprint.of_copy(lake, table, fmt)
    assert (saved.rows, saved.digest is None) == ((1000, False) if table == "t" else (0, True))
    assert only(verify(lake, table)).status == MATCHED
    change_source(lake, f"INSERT INTO s.{table} (id, name) VALUES (5000, 'later')")
    result = only(verify(lake, table))
    assert result.status == OUTDATED and "copy is intact" in result.message and "1 source rows" in result.message, result
    assert "later" in result.example and "later" not in result.message


def test_layout_does_not_matter(lake):  # noqa: F811
    export_table(lake, "t", partition_by="day", transform="month", sort_by=["name"], target_file_size="1MB")
    tableformats.register(lake, "t", "iceberg")
    tableformats.register(lake, "t", "delta")
    change_source(lake, "DELETE FROM s.t WHERE id = 3")
    assert {r.key: r.status for r in verify(lake)} == dict.fromkeys(("parquet", "iceberg", "delta"), OUTDATED)


def test_a_rewritten_iceberg_table_still_has_its_rows(lake):  # noqa: F811
    export_table(lake, "t", partition_by="day", transform="month")
    tableformats.register(lake, "t", "iceberg")
    from pg2lake.copies.lakehouse import get_catalog

    from pg2lake.doctor import health

    facts = health.gather(get_catalog(lake).load_table((lake.namespace, "t")), name="t")
    done = maintenance.apply(lake, "t", maintenance.plan(facts, health.diagnose(facts)))
    assert done.verified and not done.rolled_back
    change_source(lake, "DELETE FROM s.t WHERE id = 3")
    assert {r.key: r.status for r in verify(lake)}["iceberg"] == OUTDATED


@pytest.mark.parametrize("source_changed", [False, True])
def test_a_damaged_copy_is_named_as_such(lake, source_changed):  # noqa: F811
    export_table(lake, "t")
    _overwrite(lake, DAMAGE)
    if source_changed:
        change_source(lake, "DELETE FROM s.t WHERE id = 3")
    result = only(verify(lake))
    assert result.status == DIFFERENT and "The copy is damaged" in result.message


@pytest.mark.parametrize("change", ["ALTER TABLE s.t ADD COLUMN extra INTEGER", "ALTER TABLE s.t DROP COLUMN raw",
                                    "ALTER TABLE s.t ALTER small TYPE VARCHAR", "ALTER TABLE s.t RENAME raw TO rough"])
def test_changed_columns_do_not_make_the_copy_damaged(lake, change):  # noqa: F811
    export_table(lake, "t")
    change_source(lake, change)
    result = only(verify(lake))
    assert result.status == OUTDATED and "olumn" in result.message
    _overwrite(lake, DAMAGE)
    assert only(verify(lake)).status == DIFFERENT


@pytest.mark.parametrize("why", ["made by an earlier pg2lake", "another DuckDB"])
def test_without_a_usable_fingerprint_it_says_it_cannot_tell(lake, why):  # noqa: F811
    export_table(lake, "t")
    with sqlite3.connect(lake.warehouse / "pg2lake.db") as con:
        options = json.loads(con.execute("SELECT options FROM conversions").fetchone()[0])
        if why == "another DuckDB":
            options["fingerprint"]["duckdb"] = "1.0.0"
        else:
            del options["fingerprint"]
        con.execute("UPDATE conversions SET options = ?", (json.dumps(options),))
    assert only(verify(lake)).status == MATCHED
    change_source(lake, "DELETE FROM s.t WHERE id = 3")
    result = only(verify(lake))
    assert result.status == DIFFERENT and "to tell which" in result.message and "The copy is damaged" not in result.message


def test_a_table_counts_as_its_worst_copy():
    assert checks.worst([MATCHED, OUTDATED]) == OUTDATED and checks.worst([OUTDATED, DIFFERENT]) == DIFFERENT


# ---------------------------------------------------------------- real databases that change during the copy

def _while_writing(connect, statements, work):
    """Run `work` while another session changes the table without pause."""
    stop, errors, count = threading.Event(), [], [0]

    def write():
        try:
            run, close = connect()
            while not stop.is_set():
                count[0] += 1
                for s in statements:
                    run(s.format(i=count[0]))
            close()
        except Exception as e:
            errors.append(e)
    thread = threading.Thread(target=write)
    thread.start()
    try:
        return work()
    finally:
        stop.set()
        thread.join()
        assert not errors and count[0] > 5


CHANGES = ["UPDATE t SET v = 'w{i}' WHERE id % 97 = {i} % 97", "INSERT INTO t VALUES (100000 + {i}, 'new', 1)", "DELETE FROM t WHERE id = {i}"]


@live
def test_postgres_changing_during_the_copy(src, monkeypatch):  # noqa: F811
    src.sql(SIMPLE, FILL.replace("5000", "60000"))

    def connect():
        con = psycopg.connect(URL, autocommit=True)
        con.execute(f"SET search_path = {src.schema}")
        return con.execute, con.close

    def work():
        src.lake.convert("t", "all")
        src.lake.register("t", ["iceberg", "delta"])
        return src.lake.verify("t", engines=["duckdb", "clickhouse"])
    results = _while_writing(connect, CHANGES, work)
    assert len(results) == 8 + 5 and {r["status"] for r in results} == {"outdated"}, results
    src.lake.convert("t", "all")
    src.lake.register("t", ["iceberg", "delta"])
    results = src.lake.verify("t", engines=["duckdb", "clickhouse"])
    assert [r["target"] + ": " + r["detail"] for r in results if r["status"] != "matched"] == []


@live
def test_a_table_replication_made_is_never_called_damaged(src):  # noqa: F811
    """Its Iceberg copy doesn't hold what an earlier conversion wrote, also after replication was removed."""
    src.sql(SIMPLE, FILL)
    src.lake.convert("t")
    src.lake.register("t")
    src.sql("DELETE FROM t WHERE id = 1")
    src.cdc.init(["t"], replace=True)
    src.cdc.drop()
    src.sql("DELETE FROM t WHERE id = 2")
    found = {r["target"]: r for r in src.lake.verify("t")}
    assert found["Parquet"]["status"] == "outdated"
    iceberg = found["Iceberg (Parquet)"]
    assert iceberg["status"] == "different" and "damaged" not in iceberg["detail"]


@live
def test_exit_codes(src, monkeypatch):  # noqa: F811
    src.sql(SIMPLE, FILL)
    where = ["--url", URL, "--schema", src.schema, "--home", str(src.lake.settings.home)]
    main(["sync", "t", *where])
    src.sql("DELETE FROM t WHERE id = 1")
    with pytest.raises(SystemExit) as end:
        main(["verify", "t", "--engines", "duckdb", *where])
    assert end.value.code == 4
    from pg2lake.cli import convert as cli

    convert = cli.cmd_export
    monkeypatch.setattr(cli, "cmd_export", lambda args: (convert(args), src.sql("DELETE FROM t WHERE id = 2")))
    main(["sync", "t", *where])                                 # changed since, but the copy is what was read
    assert catalog.current(src.lake.settings.warehouse, "t", "parquet")[0].rows == 4999


@pytest.mark.skipif(not MYSQL, reason="set PG2LAKE_TEST_MYSQL to a disposable MySQL")
@pytest.mark.parametrize("engine", ["InnoDB", "MyISAM"])        # MyISAM has no snapshots at all
def test_mysql_changing_during_the_copy(tmp_path, engine):
    from test_mysql import _run

    db = f"pg2lake_fp_{os.getpid()}"
    numbers = "WITH RECURSIVE s AS (SELECT 1 AS i UNION ALL SELECT i + 1 FROM s WHERE i < 1000) SELECT i FROM s"
    _run(f"CREATE DATABASE {db}", f"CREATE TABLE {db}.t (id INT PRIMARY KEY, v VARCHAR(40), n INT) ENGINE={engine}",
         f"INSERT INTO {db}.t SELECT a.i + 1000 * (b.i - 1), CONCAT('row ', a.i), b.i FROM ({numbers}) a JOIN ({numbers}) b ON b.i <= 40")

    def connect():
        con = duckdb.connect()
        con.execute("LOAD mysql")
        con.execute(f"ATTACH '{MYSQL} database={db}' AS m (TYPE mysql)")
        return (lambda s: con.execute("CALL mysql_execute('m', ?)", [s]).fetchall()), con.close
    try:
        with pg2lake.connect(MYSQL, schema=db, kind="mysql", home=tmp_path) as lake:  # noqa: F811
            def work():
                lake.convert("t", ["parquet", "orc", "arrow"])
                return lake.verify("t")
            results = _while_writing(connect, CHANGES, work)
            assert {r["status"] for r in results} == {"outdated"}, results
            lake.convert("t", ["parquet", "orc", "arrow"])
            assert {r["status"] for r in lake.verify("t")} == {"matched"}
    finally:
        _run(f"DROP DATABASE {db}")


@pytest.mark.skipif(not os.environ.get("PG2LAKE_TEST_S3"), reason="set PG2LAKE_TEST_S3 to a disposable S3 server")
def test_a_copy_in_s3(lake, monkeypatch):  # noqa: F811
    export_table(lake, "t", folder=s3_folder(monkeypatch))
    assert only(verify(lake)).status == MATCHED
    change_source(lake, "DELETE FROM s.t WHERE id = 3")
    assert only(verify(lake)).status == OUTDATED
