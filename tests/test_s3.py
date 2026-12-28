"""Copies in S3, against a real S3-compatible server.

Set PG2LAKE_TEST_S3 to a disposable one, as http://ACCESS_KEY:SECRET_KEY@host:port (keys percent-encoded). For example,
SeaweedFS in Docker: see docs/PROJECT.md, "Tests". The tests make a bucket there. Or set it to s3://bucket/folder in a real AWS bucket, with the login in AWS_ACCESS_KEY_ID and so on.
"""

import io
import os
import uuid
import zipfile
from pathlib import Path

import duckdb
import pytest

from pg2lake.connection import config
from pg2lake.connection.config import Settings
from pg2lake.copies import catalog, details, disk_use, formats, tableformats
from pg2lake.copies import destination as copy_destination
from pg2lake.copies.export import PART_COL, source_query
from pg2lake.query import runner
from pg2lake.query.engines import ClickHouseEngine, DuckDBEngine
from pg2lake.storage import s3, s3_copies

from lake_fixture import ODD_NAMES, write_odd_names
from s3_server import s3_folder

URL = os.environ.get("PG2LAKE_TEST_S3")
needs_s3 = pytest.mark.skipif(not URL, reason="set PG2LAKE_TEST_S3 to a disposable S3 server")
ON_S3 = [f for f in formats.FORMATS if f not in s3_copies.UNREADABLE]
ROWS = 3000
AWS = ("ACCESS_KEY_ID", "SECRET_ACCESS_KEY", "SESSION_TOKEN", "REGION", "DEFAULT_REGION", "ENDPOINT_URL", "ENDPOINT_URL_S3")
OWN_LOGIN = {k: v for k, v in os.environ.items() if k in {f"AWS_{a}" for a in AWS}}


@pytest.fixture(autouse=True)
def no_login(monkeypatch, tmp_path):
    """Never the login of whoever runs the tests."""
    for k in ("CONFIG_FILE", "SHARED_CREDENTIALS_FILE"):
        monkeypatch.setenv(f"AWS_{k}", str(tmp_path / "none"))
    for k in ("PROFILE", *AWS):
        monkeypatch.delenv(f"AWS_{k}", raising=False)
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")


@pytest.fixture
def settings(tmp_path):
    return Settings(dsn="", schema="public", home=tmp_path, out_dir=tmp_path / "out", warehouse=tmp_path / "warehouse",
                    namespace="public")


@pytest.fixture
def folder(monkeypatch):
    """A new folder, with the login in the environment. For s3://bucket/folder, inside that
    folder of a real bucket, using the AWS_ variables the tests were started with; its files are deleted afterwards."""
    if s3.is_s3(URL):
        for k, value in OWN_LOGIN.items():
            monkeypatch.setenv(k, value)
        place = f"{s3.clean(URL)}/{uuid.uuid4().hex[:10]}/my lake"
        yield place
        monkeypatch.undo()
        for k, value in OWN_LOGIN.items():
            monkeypatch.setenv(k, value)
        s3.delete_folder(place.rpartition("/")[0])
        return
    yield s3_folder(monkeypatch)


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


def leftovers(folder):
    """Temporary files and folders in S3, and folders without files. s3.files doesn't list folders."""
    from pyarrow.fs import FileSelector, FileType

    found = s3.filesystem(folder).get_file_info(FileSelector(folder.removeprefix("s3://"), recursive=True))
    files = [f.path for f in found if f.type == FileType.File]
    return [f.path for f in found if ".pg2lake" in f.path
            or f.type == FileType.Directory and not any(n.startswith(f.path + "/") for n in files)]


CHECK = "SELECT count(*), sum(id), sum(price), min(day), max(day), max(name) FROM t"


@needs_s3
def test_every_format_reads_back_exactly(settings, con, folder):
    for fmt in ON_S3:
        convert(settings, con, folder, fmt, part="day" if fmt == "parquet" else None)
    duck = DuckDBEngine(settings)
    assert duck.problems == {} and sorted(duck.targets) == sorted(ON_S3)
    expected = con.execute(CHECK).fetchall()
    for fmt in ON_S3:
        r = duck.run(CHECK, fmt, runs=1)
        assert r.rows == expected, (fmt, r.error)
        assert duck.run("SELECT * FROM t LIMIT 1", fmt, runs=1).columns == ["id", "name", "day", "price"]     # no folder column
    assert leftovers(folder) == []                       # nothing temporary is left
    assert tableformats.status(settings, "t", "lance").ok
    assert {r["format"] for r in disk_use.report(settings, "t")} == set(ON_S3)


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
    assert leftovers(folder) == []


@needs_s3
def test_changed_files_are_noticed(settings, con, folder):
    c = convert(settings, con, folder, "parquet")
    s3.delete(c.location, c.options["files"])
    convert(settings, con, folder, "orc")
    duck = DuckDBEngine(settings)
    assert "gone or were changed" in duck.run(CHECK, "parquet", runs=1).error
    assert duck.run(CHECK, "orc", runs=1).rows == con.execute(CHECK).fetchall()          # the others still work


@needs_s3
def test_only_the_copies_a_query_names_are_opened(settings, con, folder):
    for fmt in ("parquet", "orc"):
        convert(settings, con, folder, fmt)
        convert(settings, con, folder, fmt, table="My T")
    duck = DuckDBEngine(settings)
    everything = {(f, t) for f in ("parquet", "orc") for t in ("t", "My T")}
    assert duck.waiting == everything == duck.in_s3
    both = 'SELECT count(*) FROM T JOIN orc."My T" USING (id)'                           # any case, and another copy by its full name
    assert duck.run(both, "parquet", runs=1).rows == [(ROWS,)]
    assert duck.waiting == {("orc", "t"), ("parquet", "My T")}
    assert "Parser" in duck.run("SELECT * FROM t WHERE (", "parquet", runs=1).error


@needs_s3
def test_places_that_cannot_be_used(settings, con, folder, monkeypatch):
    s3_copies.check(folder, "parquet", "t")
    assert s3.files(folder) == {}                                                        # the check leaves nothing
    convert(settings, con, folder, "parquet")
    other = Settings(**{**settings.__dict__, "warehouse": settings.home / "other"})
    copy_destination.check_unused(settings, folder, "t", "parquet")                      # its own: fine
    with pytest.raises(ValueError, match="already has files that this project doesn't use"):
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
                    f"aws_secret_access_key = {os.environ['AWS_SECRET_ACCESS_KEY']}\n"
                    + (f"aws_session_token = {token}\n" if (token := os.environ.get("AWS_SESSION_TOKEN")) else ""))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(file))
    monkeypatch.delenv("AWS_ACCESS_KEY_ID")
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY")
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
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
    parquet, lance = details.list_copies(settings, "t", duck)
    assert parquet.ready and str(parquet.path).startswith("s3://")
    assert parquet.bytes == sum(n for name, n in s3.files(parquet.path).items() if name.endswith(".parquet")) > 0
    assert details.preview(duck, parquet, 5).num_rows == 5
    assert details.download_name(parquet) == "t.parquet" and details.download(duck, parquet)[:4] == b"PAR1"
    names = zipfile.ZipFile(io.BytesIO(details.download(duck, lance))).namelist()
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

def test_login_of_the_aws_tool(tmp_path, monkeypatch):
    """`aws login` can only be read through the tool. Its keys are kept until shortly before they end."""
    tool, keys = tmp_path / "bin" / "aws", {"AccessKeyId": "one", "SecretAccessKey": "s", "SessionToken": "t"}
    tool.parent.mkdir()

    def answer(expires, code=0, **changed):
        import json

        text = json.dumps({**keys, **changed, "Expiration": expires})
        tool.write_text(f"#!/bin/sh\necho x >> {tmp_path}/calls\necho '{text}'\nexit {code}\n")
        tool.chmod(0o755)

    monkeypatch.setenv("PATH", f"{tool.parent}:/usr/bin:/bin")
    monkeypatch.setattr(s3, "_asked", {})
    answer("2999-01-01T00:00:00+00:00")
    assert s3._keys() == {"access_key_id": "one", "secret_access_key": "s", "session_token": "t"}
    answer("2999-01-01T00:00:00+00:00", AccessKeyId="two")
    assert s3.login_name() == "one" and len((tmp_path / "calls").read_text().split()) == 1     # not asked twice
    s3._asked.update({k: (0, v) for k, (_, v) in s3._asked.items()})                            # it ended
    assert s3.login_name() == "two"
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "mine")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    assert s3.login_name() == "mine"                                                           # keys of your own win
    monkeypatch.delenv("AWS_ACCESS_KEY_ID")
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY")
    s3._asked.clear()
    answer("2999-01-01T00:00:00+00:00", code=1)
    assert s3._keys() == {}                                                                    # signed out


@needs_s3
def test_a_new_login_reopens_the_copies(settings, con, folder, monkeypatch):
    convert(settings, con, folder, "parquet")
    duck, name = DuckDBEngine(settings), s3.login_name()
    first = duck.con
    for _ in range(2):
        duck.run("SELECT count(*) FROM t", "parquet", runs=1)
    assert duck.con is first
    monkeypatch.setattr(s3, "login_name", lambda: name + " renewed")
    assert duck.run("SELECT count(*) FROM t", "parquet", runs=1).rows == [(ROWS,)] and duck.con is not first

def test_addresses(settings):
    assert copy_destination.resolve(settings, " s3://my-bucket//a b/é/ ") == "s3://my-bucket/a b/é"
    assert copy_destination.resolve(settings, "S3://my-bucket") == "s3://my-bucket"
    assert s3_copies.location("s3://b-1/x", "lance", "t") == "s3://b-1/x/lance/t.lance"
    for bad in ("s3://", "s3://Bucket/x", "s3://KEY:hunter22@bucket/x", "s3://bucket/a=1", "s3://bucket/a/../b", "s3://bucket/a?b"):
        with pytest.raises(ValueError) as e:
            copy_destination.resolve(settings, bad)
        assert "hunter22" not in str(e.value)
    from pg2lake.cdc import destination

    assert destination.resolve_folder(settings, " s3://bucket//x/") == "s3://bucket/x"
    assert destination.table_folder(settings, "s3://bucket/x", "t") == "s3://bucket/x/public/t"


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
