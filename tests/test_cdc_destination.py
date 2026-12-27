"""Choosing the folder replicated tables are written to (the last tests need the Postgres of test_cdc_postgres.py)."""

from pathlib import Path

import pytest
from test_app_cdc import app, click, live
from test_app_history import go_to, open_page
from test_cdc_postgres import FILL, SIMPLE, src  # noqa: F401  (src is a fixture)

from pg2lake.cdc import destination, iceberg, state
from pg2lake.connection.config import make_settings
from pg2lake.copies import disk_use, lakehouse
from pg2lake.doctor import health, maintenance


@pytest.fixture
def settings(tmp_path):
    """Settings of a project that hasn't copied anything."""
    return make_settings("postgresql://u@localhost:1/db", home=tmp_path / "project")


def test_which_folders_are_accepted(settings, tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    assert destination.resolve_folder(settings, " ") == settings.warehouse
    assert destination.resolve_folder(settings, "~/my lake/é") == tmp_path.resolve() / "my lake" / "é"
    assert not (tmp_path / "my lake").exists()                           # only looked at
    (tmp_path / "file").touch()
    (tmp_path / "locked").mkdir(mode=0o500)
    for text, reason in {"lake": "full path", str(tmp_path / "a*b"): "can't contain", f"{tmp_path}/file/x": "is a file",
                         f"{tmp_path}/locked/x": "may not write", str(settings.out_dir / "x"): "managed by pg2lake",
                         str(settings.warehouse / "cdc-log"): "managed by pg2lake"}.items():
        with pytest.raises(ValueError, match=reason):
            destination.resolve_folder(settings, text)


def test_a_folder_in_use_is_refused(settings, tmp_path):
    mine = tmp_path / "lake" / "public" / "orders" / "data" / "precious.parquet"
    mine.parent.mkdir(parents=True)
    destination.check_unused(settings, tmp_path / "lake", ["orders"])    # empty folders are fine
    mine.touch()
    with pytest.raises(ValueError, match="already has files"):
        destination.check_unused(settings, tmp_path / "lake", ["orders"])
    destination.check_unused(settings, tmp_path / "lake", ["customer"])


@live
def test_everything_works_in_another_folder(src, tmp_path):  # noqa: F811
    folder = tmp_path / "my läke"
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=str(folder), retention_s=0)
    s, table_folder = src.lake.settings, folder.resolve() / src.schema / "t"
    kept = src.cdc.snapshot("keep")
    for i in range(3):
        src.sql(f"UPDATE t SET v = '{i}' WHERE id = {i + 1}")
        src.check("t", engines="duckdb,clickhouse")
    table = lakehouse.get_catalog(s).load_table((s.namespace, "t"))
    files = [Path(t.file.file_path.removeprefix("file://")) for t in table.scan().plan_files()]
    assert files and all(f.is_relative_to(table_folder) for f in [*files, Path(table.metadata_location.removeprefix("file://"))])
    assert not (s.warehouse / s.namespace / "t").exists() and src.cdc.status()["folder"] == str(folder.resolve())
    assert next(r for r in disk_use.report(s, "t") if r["format"] == "iceberg")["rows"] == 5000
    facts = health.gather(table, name="t")
    maintenance.apply(s, "t", maintenance.plan(facts, health.diagnose(facts), retention_s=0))
    src.sql("DELETE FROM t WHERE id = 1")
    src.check("t", engines="duckdb,clickhouse")
    from pg2lake.cdc import versions
    assert versions.read(s, "t", kept.tables["t"].version, limit=9999).num_rows == 5000

    # Moving to another folder leaves nothing behind but empty folders; a second project can't take over this one.
    src.cdc.drop()
    src.cdc.init(["t"], folder=str(tmp_path / "second"), replace=True)
    src.check("t")
    assert not [p for p in folder.rglob("*") if p.is_file()]
    src.cdc.drop()
    src.cdc.init(["t"], folder=str(tmp_path / "second"), replace=True)     # the same folder again
    src.check("t")
    other = src.lake.settings.__class__(**{**s.__dict__, "home": tmp_path / "p2", "warehouse": tmp_path / "p2" / "warehouse"})
    with pytest.raises(ValueError, match="already has files"):
        destination.check_unused(other, (tmp_path / "second").resolve(), ["t"])


@live
def test_failure_cleans_up_and_a_missing_disk_loses_nothing(src, tmp_path, monkeypatch):  # noqa: F811
    folder = tmp_path / "disk"
    src.sql(SIMPLE, FILL)

    def crash(*_, **__):
        raise RuntimeError("crash")

    with monkeypatch.context() as m:
        m.setattr(iceberg, "create_table", crash)
        with pytest.raises(RuntimeError, match="crash"):
            src.cdc.init(["t"], folder=str(folder))
    assert not [p for p in folder.rglob("*") if p.is_file()] and state.load(src.lake.settings.warehouse) is None

    src.cdc.init(["t"], folder=str(folder))
    src.sql("UPDATE t SET v = 'x' WHERE id = 1")
    folder.rename(tmp_path / "unplugged")
    with pytest.raises(Exception):
        src.cdc.run_once()
    assert not folder.exists()                                            # nothing written in its place
    (tmp_path / "unplugged").rename(folder)
    src.check("t")


@live
def test_choosing_a_folder_in_the_setup(src, tmp_path):  # noqa: F811
    (tmp_path / "disks" / "big").mkdir(parents=True)
    src.sql(SIMPLE, FILL)
    at = click(app(src.lake.settings), "Set up replication")
    at.multiselect[0].select("t").run()
    click(at, "Next"), click(at, "Next")
    assert at.radio[0].options == ["This computer", "Amazon S3"] and at.text_input[0].value == str(src.lake.settings.warehouse)
    at.text_input[0].input("lake").run()
    assert "full path" in at.error[0].value and next(b for b in at.button if b.label == "Next").disabled
    at.text_input[0].input(str(tmp_path / "disks")).run()
    at.selectbox[0].select("big").run()                                   # in the folder browser
    click(at, "Use this folder")
    assert at.text_input[0].value == str(tmp_path / "disks" / "big") and not at.error
    click(at, "Next"), click(at, "Back")
    assert at.text_input[0].value == str(tmp_path / "disks" / "big")
    click(at, "Next"), click(at, "Next")
    next(c for c in at.checkbox if c.label.startswith("Start")).uncheck().run()
    click(at, "Take the first snapshot")
    assert not at.error and list((tmp_path / "disks" / "big" / src.schema / "t" / "metadata").glob("*.json"))


@live
def test_pages_explain_a_missing_folder(src, tmp_path, press):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=str(tmp_path / "disk"))
    (tmp_path / "disk").rename(tmp_path / "unplugged")
    s = src.lake.settings
    at = open_page(s, "tables")
    for path in ("tables", "snapshots", "changes", "convert", "storage", "doctor", "query", "benchmark", "replication"):
        go_to(at, path)
        assert "files of t can't be found" in at.error[0].value and not [b for b in at.button if b.label == "Remove from the list"]
    (tmp_path / "unplugged").rename(tmp_path / "disk")
    click(at, "Check again")
    assert not at.error
    src.check("t")

    (tmp_path / "disk").rename(tmp_path / "gone")
    go_to(at, "replication")
    press(at)
    next(c for c in at.checkbox if c.label.startswith("I understand")).check().run()
    click(at, "Stop replicating")
    assert state.load(s.warehouse) is None and src.slots() == 0
    go_to(at, "storage")
    click(at, "Remove from the list")
    assert not at.error and lakehouse.versions(s) == ()
    src.cdc.init(["t"], folder=str(tmp_path / "disk"))
    src.check("t")


@live
def test_a_reconnected_table_can_be_replaced(src, tmp_path):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], folder=str(tmp_path / "disk"))
    with pytest.raises(ValueError, match="kept up to date by CDC"):
        lakehouse.drop_table(src.lake.settings, "t")
    (tmp_path / "disk").rename(tmp_path / "unplugged")
    src.cdc.drop()                                                        # while its disk is away
    (tmp_path / "unplugged").rename(tmp_path / "disk")
    src.cdc.init(["t"], folder=str(tmp_path / "disk"), replace=True)
    src.check("t")
