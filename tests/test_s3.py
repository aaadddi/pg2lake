"""Copies in S3, against a real S3-compatible server.

Set PG2LAKE_TEST_S3 to a disposable one, as http://ACCESS_KEY:SECRET_KEY@host:port (keys percent-encoded). For example,
SeaweedFS in Docker: see docs/PROJECT.md, "Tests". The tests make a bucket of their own.
"""

import io
import os
import uuid
import zipfile
from pathlib import Path
from urllib.parse import unquote, urlparse

import duckdb
import pytest
from lake_fixture import ODD_NAMES, write_odd_names

from pg2lake import catalog, config, copies, copy_destination, formats, runner, s3, s3_copies, storage, tableformats
from pg2lake.config import Settings
from pg2lake.engines import ClickHouseEngine, DuckDBEngine
from pg2lake.export import PART_COL, source_query

URL = os.environ.get("PG2LAKE_TEST_S3")
needs_s3 = pytest.mark.skipif(not URL, reason="set PG2LAKE_TEST_S3 to a disposable S3 server")
ON_S3 = [f for f in formats.FORMATS if f not in s3_copies.UNREADABLE]
ROWS = 3000
AWS = ("ACCESS_KEY_ID", "SECRET_ACCESS_KEY", "SESSION_TOKEN", "REGION", "DEFAULT_REGION", "ENDPOINT_URL", "ENDPOINT_URL_S3")


@pytest.fixture(autouse=True)
def no_login(monkeypatch):
    """Never the login of whoever runs the tests."""
    for k in AWS:
        monkeypatch.delenv(f"AWS_{k}", raising=False)
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")


@pytest.fixture
def settings(tmp_path):
    return Settings(dsn="", schema="public", home=tmp_path, out_dir=tmp_path / "out", warehouse=tmp_path / "warehouse",
                    namespace="public")


@pytest.fixture
def folder(monkeypatch):
    """A folder in a new bucket, with the login in the environment."""
    u = urlparse(URL)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", unquote(u.username))
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", unquote(u.password))
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", f"{u.scheme}://{u.hostname}:{u.port}")
    from pyarrow.fs import S3FileSystem

    bucket = f"pg2lake-test-{uuid.uuid4().hex[:10]}"
    S3FileSystem(access_key=unquote(u.username), secret_key=unquote(u.password), scheme=u.scheme, region="us-east-1",
                 endpoint_override=f"{u.hostname}:{u.port}", allow_bucket_creation=True).create_dir(bucket)
    return f"s3://{bucket}/my lake"


@pytest.fixture
def con():
    c = duckdb.connect()
    c.execute(f"CREATE TABLE t AS SELECT range::BIGINT AS id, 'é '||range AS name, DATE '2020-01-01' + range::INTEGER AS day,"
              f" (range*1.25)::DECIMAL(15,2) AS price FROM range({ROWS})")
    return c


def convert(settings, con, folder, fmt, table="t", query=None, part=None):
    """What export_table does after reading the source."""
    local = formats.location(settings.home / uuid.uuid4().hex, fmt, table)
    if query is None:
        query = source_query("t", part, "year", None)
    rows = formats.write(con, query, fmt, local, 1024**3, PART_COL if part else None)
    m = formats.measure(fmt, local)
    files, replaced = s3_copies.publish(local, folder, fmt, table)
    c = catalog.record(settings.warehouse, catalog.Conversion(
        source_table=table, format=fmt, location=s3_copies.location(folder, fmt, table),
        options={"files": files, "folder": folder}, rows=rows, data_files=m["data_files"], data_bytes=m["data_bytes"],
        file_sizes=m["file_sizes"], metadata_files=m["metadata_files"], metadata_bytes=m["metadata_bytes"], write_seconds=0.1))
    if replaced:
        s3.delete(c.location, replaced)
    return c


CHECK = "SELECT count(*), sum(id), sum(price), min(day), max(day), max(name) FROM t"


@needs_s3
def test_every_format_reads_back_exactly(settings, con, folder):
    for fmt in ON_S3:
        convert(settings, con, folder, fmt, part="day" if fmt == "parquet" else None)
    duck = DuckDBEngine(settings)
    assert duck.problems == {} and sorted(duck.targets) == sorted(ON_S3)
    expected = con.execute(CHECK).fetchall()
    for fmt in ON_S3:
        assert duck.run(CHECK, fmt, runs=1).rows == expected, fmt
        assert duck.run("SELECT * FROM t LIMIT 1", fmt, runs=1).columns == ["id", "name", "day", "price"]     # no folder column
    assert not [n for n in s3.files(folder) if ".pg2lake" in n]                       # nothing temporary is left
    assert tableformats.status(settings, "t", "lance").ok
    assert {r["format"] for r in storage.report(settings, "t")} == set(ON_S3)


@needs_s3
def test_converting_again_replaces_the_copy(settings, con, folder):
    for fmt in ON_S3:
        convert(settings, con, folder, fmt)
        other = convert(settings, con, folder, fmt, table="t2")                          # a name that starts the same
        c = convert(settings, con, folder, fmt, query="SELECT * FROM t WHERE id < 10")
        assert set(s3.files(c.location)) == set(c.options["files"])                       # the old files are gone
        assert set(s3.files(other.location)) == set(other.options["files"])               # the neighbour's are not
        assert DuckDBEngine(settings).run("SELECT count(*) FROM t", fmt, runs=1).rows == [(10,)]


@needs_s3
@pytest.mark.parametrize("step", ["upload", "copy", "copy the version"])
def test_a_failed_upload_keeps_the_earlier_copy(settings, con, folder, monkeypatch, step):
    before = {fmt: convert(settings, con, folder, fmt) for fmt in ("parquet", "lance")}
    real, calls = s3.copy, []

    def copy(source, target, names):
        calls.append(names)
        if step == "copy the version" and len(calls) % 2:
            return real(source, target, names)
        real(source, target, dict(list(names.items())[:1])) if step == "copy" else None
        raise ValueError("lost the connection")

    def upload(*_):
        raise ValueError("lost the connection")

    monkeypatch.setattr(s3, "copy", copy)
    if step == "upload":
        monkeypatch.setattr(s3, "upload", upload)
    for fmt, c in before.items():
        with pytest.raises(ValueError, match="lost the connection"):
            convert(settings, con, folder, fmt, query="SELECT * FROM t WHERE id < 10")
        assert s3.files(c.location) == c.options["files"], fmt
        assert DuckDBEngine(settings).run("SELECT count(*) FROM t", fmt, runs=1).rows == [(ROWS,)]
    assert not [n for n in s3.files(folder) if ".pg2lake" in n]


@needs_s3
def test_changed_files_are_noticed(settings, con, folder):
    c = convert(settings, con, folder, "parquet")
    s3.delete(c.location, c.options["files"])
    convert(settings, con, folder, "orc")
    duck = DuckDBEngine(settings)
    assert "gone or were changed" in duck.problems["parquet.t"] and list(duck.targets) == ["orc"]


@needs_s3
def test_places_that_cannot_be_used(settings, con, folder, monkeypatch):
    s3_copies.check(folder, "parquet", "t")
    assert s3.files(folder) == {}                                                        # the check leaves nothing
    convert(settings, con, folder, "parquet")
    other = Settings(**{**settings.__dict__, "warehouse": settings.home / "other"})
    copy_destination.check_unused(settings, folder, "t", "parquet")                      # its own: fine
    with pytest.raises(ValueError, match="don't belong to this project"):
        copy_destination.check_unused(other, folder, "t", "parquet")
    with pytest.raises(ValueError, match="bucket doesn't exist"):
        s3_copies.check("s3://pg2lake-no-such-bucket/x", "parquet", "t")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "wrong-secret")
    with pytest.raises(ValueError, match="secret key is wrong") as e:
        s3_copies.check(folder, "parquet", "t")
    assert "wrong-secret" not in str(e.value)


@needs_s3
def test_login_from_the_aws_credentials_file(settings, con, folder, tmp_path, monkeypatch):
    file = tmp_path / "credentials"
    file.write_text(f"[default]\naws_access_key_id = {os.environ['AWS_ACCESS_KEY_ID']}\n"
                    f"aws_secret_access_key = {os.environ['AWS_SECRET_ACCESS_KEY']}\n")
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(file))
    monkeypatch.delenv("AWS_ACCESS_KEY_ID")
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY")
    s3._client.cache_clear()
    for fmt in ON_S3:
        convert(settings, con, folder, fmt)
    duck = DuckDBEngine(settings)
    assert duck.problems == {}
    assert all(duck.run("SELECT count(*) FROM t", f, runs=1).rows == [(ROWS,)] for f in ON_S3)


@needs_s3
def test_odd_column_names_and_empty_tables(settings, con, folder, tmp_path):
    local = write_odd_names(con, tmp_path / "odd", "avro")
    files, _ = s3_copies.publish(local, folder, "avro", "odd")
    catalog.record(settings.warehouse, catalog.Conversion("odd", "avro", s3_copies.location(folder, "avro", "odd"),
                                                          {"files": files}, 1, 1, 1, [1], 0, 0, 0.1))
    for fmt in ON_S3:
        convert(settings, con, folder, fmt, table="empty", query="SELECT * FROM t WHERE false")
    duck = DuckDBEngine(settings)
    assert duck.problems == {} and duck.run("SELECT * FROM odd", "avro", runs=1).columns == ODD_NAMES
    assert all(duck.run("SELECT count(*) FROM empty", f, runs=1).rows == [(0,)] for f in ON_S3)


@needs_s3
def test_looking_at_and_downloading_copies(settings, con, folder):
    convert(settings, con, folder, "parquet")
    convert(settings, con, folder, "lance")
    duck = DuckDBEngine(settings)
    parquet, lance = copies.list_copies(settings, "t", duck)
    assert parquet.ready and str(parquet.path).startswith("s3://")
    assert parquet.bytes == sum(n for name, n in s3.files(parquet.path).items() if name.endswith(".parquet")) > 0
    assert copies.preview(duck, parquet, 5).num_rows == 5
    assert copies.download_name(parquet) == "t.parquet" and copies.download(duck, parquet)[:4] == b"PAR1"
    names = zipfile.ZipFile(io.BytesIO(copies.download(duck, lance))).namelist()
    assert any(n.startswith("t.lance/_versions/") for n in names) and any(n.startswith("t.lance/data/") for n in names)


@needs_s3
def test_other_engines_and_table_formats_say_why_not(settings, con, folder):
    pytest.importorskip("chdb")
    convert(settings, con, folder, "parquet")
    engines = {"clickhouse": ClickHouseEngine(settings)}
    assert engines["clickhouse"].problems == {} and "parquet" not in engines["clickhouse"].targets
    assert runner.missing_copies(engines, "SELECT * FROM t", ["clickhouse:parquet"]) == \
        {"clickhouse:parquet": s3_copies.ONLY_DUCKDB}
    with pytest.raises(ValueError, match="is in S3"):
        tableformats.register(settings, "t", "iceberg")
    assert tableformats.status(settings, "t", "delta").state == "not registered"


# ---- without a server

def test_addresses(settings):
    assert copy_destination.resolve(settings, " s3://my-bucket//a b/é/ ") == "s3://my-bucket/a b/é"
    assert copy_destination.resolve(settings, "S3://my-bucket") == "s3://my-bucket"
    assert s3_copies.location("s3://b-1/x", "lance", "t") == "s3://b-1/x/lance/t.lance"
    for bad in ("s3://", "s3://Bucket/x", "s3://KEY:hunter22@bucket/x", "s3://bucket/a=1", "s3://bucket/a/../b", "s3://bucket/a?b"):
        with pytest.raises(ValueError) as e:
            copy_destination.resolve(settings, bad)
        assert "hunter22" not in str(e.value)
    from pg2lake.cdc import destination

    with pytest.raises(ValueError, match="Only converted copies"):
        destination.resolve_folder(settings, "s3://bucket/x")


def test_vortex_is_left_out():
    assert copy_destination.formats_for("s3://b/x", ["parquet", "vortex"]) == (["parquet"], ["vortex"])
    assert copy_destination.formats_for("/tmp/x", ["parquet", "vortex"]) == (["parquet", "vortex"], [])
    with pytest.raises(ValueError, match="can't be kept in S3"):
        s3_copies.check("s3://bucket/x", "vortex", "t")


def test_login_comes_from_one_place(tmp_path, monkeypatch):
    monkeypatch.delenv("PG2LAKE_CONFIG", raising=False)
    monkeypatch.setattr(config, "_START_DIR", str(tmp_path))
    assert config.s3_login() == {}
    (tmp_path / "pg2lake.toml").write_text('[s3]\naccess_key_id = "file"\nsecret_access_key = "fs"\nsession_token = "ft"\n'
                                           'region = "eu-west-1"\nendpoint = "http://h:1"\n')
    assert config.s3_login() == {"access_key_id": "file", "secret_access_key": "fs", "session_token": "ft",
                                 "region": "eu-west-1", "endpoint": "http://h:1"}
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "env")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "es")
    found = config.s3_login()
    assert found["access_key_id"] == "env" and "session_token" not in found and found["region"] == "eu-west-1"
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY")
    with pytest.raises(ValueError, match="both") as e:
        config.s3_login()
    assert "fs" not in str(e.value).split()
