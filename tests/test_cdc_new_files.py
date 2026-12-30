"""Data files of a write that fails: none is left, also of those that PyIceberg writes at the same time (storage/iceberg_files.py)."""

import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from pg2lake.cdc import iceberg
from pg2lake.connection.duck import connect as connect_duckdb
from pg2lake.storage import iceberg_files


def options(folder) -> dict:
    """Of a catalog in this folder."""
    return {"uri": f"sqlite:///{folder}/catalog.db", "warehouse": f"file://{folder}/warehouse",
            "py-io-impl": "pg2lake.storage.iceberg_files.TableIO"}


@pytest.fixture
def table(tmp_path):
    """An Iceberg table in which every few rows become a file of their own."""
    catalog = SqlCatalog("test", **options(tmp_path))
    catalog.create_namespace("n")
    yield catalog.create_table("n.t", pa.schema([("id", pa.int64())]), properties={"write.target-file-size-bytes": "20000"})
    catalog.close()


def files(table) -> list:
    """What is in its data folder."""
    return list(Path(iceberg_files.plain(table.location())).glob("data/**/*.parquet"))


ROWS = "SELECT range AS id FROM range(20000)"


def test_all_files_are_written(table):
    """Without an error nothing is different."""
    with connect_duckdb() as con:
        new = iceberg._write_files(con, table, ROWS)
    assert len(new) == len(files(table)) > 3 and sum(f.record_count for f in new) == 20000
    assert all(f.file_size_in_bytes == Path(iceberg_files.plain(f.file_path)).stat().st_size for f in new)


@pytest.mark.parametrize("stuck", ["before it is there", "when it is open"])
def test_a_write_that_takes_longer_than_the_wait(table, monkeypatch, stuck):
    """The error is told in time, and the file is deleted when its writing ends at last."""
    create, go_on = iceberg_files.PyArrowFileIO.new_output, threading.Event()

    def new_output(io, location):
        """The first file fails, and the second one hangs. Its name has its number, 00000-1-..., as threads may begin in any order."""
        file, number = create(io, location), int(location.rsplit("/", 1)[1].split("-")[1])
        make = file.create

        def hangs(overwrite=False):
            """Until the test lets it go on."""
            if number == 0:
                time.sleep(0.1)
                raise OSError("disk full")
            stream = make(overwrite) if stuck == "when it is open" else None
            if number == 1:
                go_on.wait(20)
            return stream or make(overwrite)
        file.create = hangs
        return file
    monkeypatch.setattr(iceberg_files.PyArrowFileIO, "new_output", new_output)
    monkeypatch.setattr(iceberg_files.NewFiles, "LONGEST_WAIT_S", 0.3)
    began = time.monotonic()
    with connect_duckdb() as con, pytest.raises(OSError, match="disk full"):
        iceberg._write_files(con, table, ROWS)
    assert time.monotonic() - began < 5
    working = [t for t in threading.enumerate() if t.name == "pg2lake-new-files"]
    assert len(working) == 1
    go_on.set()
    working[0].join(10)
    assert not working[0].is_alive() and files(table) == []


AT_EXIT = """
import sys, threading, time
import test_cdc_new_files as t
from pg2lake.storage import iceberg_files
create, writing = iceberg_files.PyArrowFileIO.new_output, threading.Event()
def new_output(io, location):
    file, number = create(io, location), int(location.rsplit("/", 1)[1].split("-")[1])
    make = file.create
    def slow(overwrite=False):
        if number == 0:
            writing.wait(20)                     # the slow one has begun
            raise OSError("disk full")
        if number == 1:
            writing.set()
            time.sleep(1.5)
        return make(overwrite)
    file.create = slow
    return file
iceberg_files.PyArrowFileIO.new_output, iceberg_files.NewFiles.LONGEST_WAIT_S = new_output, 0.1
if sys.argv[2] == "no thread":                   # as if the process ended before the thread looked again
    delete = iceberg_files.NewFiles._delete
    iceberg_files.NewFiles._delete = lambda files, ends: None if ends == float("inf") else delete(files, ends)
with t.connect_duckdb() as con:
    try:
        t.iceberg._write_files(con, t.SqlCatalog("test", **t.options(sys.argv[1])).load_table("n.t"), t.ROWS)
    except OSError as error:
        print(error, writing.is_set())
"""


@pytest.mark.parametrize("thread", ["thread", "no thread"])
def test_the_process_ends_before_a_slow_write(table, tmp_path, thread):
    """Python waits for the write itself, and then its file is deleted."""
    done = subprocess.run([sys.executable, "-c", AT_EXIT, str(tmp_path), thread], capture_output=True, text=True, timeout=60,
                          env=os.environ | {"PYTHONPATH": os.pathsep.join([str(Path(__file__).parent), *sys.path])})
    assert done.returncode == 0 and done.stdout == "disk full True\n", done.stderr
    assert files(table) == []


@pytest.mark.parametrize("failing", [0, 2])
def test_nothing_is_left_after_an_error(table, monkeypatch, failing):
    """One file can't be written, while others are still open or done already."""
    create, lock, opened, late = iceberg_files.PyArrowFileIO.new_output, threading.Lock(), [], []

    def new_output(io, location):
        """The file with this number fails, and those after it take longer."""
        file = create(io, location)
        with lock:
            number = len(opened)
            opened.append(location)
        make = file.create

        def slowly(overwrite=False):
            """Open it, and be slow with it."""
            if number == failing:
                time.sleep(0.1)
                raise OSError("disk full")
            stream = make(overwrite)
            if number > failing:
                time.sleep(0.4)
                late.append(number)
            return stream
        file.create = slowly
        return file
    monkeypatch.setattr(iceberg_files.PyArrowFileIO, "new_output", new_output)
    with connect_duckdb() as con, pytest.raises(OSError, match="disk full"):
        iceberg._write_files(con, table, ROWS)
    left = files(table)
    time.sleep(0.6)
    assert left == files(table) == [] and late
