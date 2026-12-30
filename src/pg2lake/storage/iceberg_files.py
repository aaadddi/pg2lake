"""The files of an Iceberg table, on this computer or in S3.

PyIceberg writes addresses: file:///folder/x or s3://bucket/folder/x. The rest of pg2lake uses plain paths for files
on this computer; an address in S3 stays as it is (`plain`).
"""

import atexit
import contextlib
import math
import threading
import time
from pathlib import Path

from pyiceberg.io.pyarrow import PyArrowFileIO

from ..copies.catalog import is_s3


class TableIO(PyArrowFileIO):
    """PyIceberg's own file access, but with pg2lake's S3 login, which is renewed while a long commit runs."""

    def __init__(self, properties=None):
        """PyIceberg keeps the first S3 client it makes. s3.filesystem() keeps one per login instead."""
        super().__init__(properties or {})
        kept = self.fs_by_scheme
        self.fs_by_scheme = lambda scheme, netloc=None: (
            self._initialize_s3_fs(netloc) if scheme == "s3" else kept(scheme, netloc))

    def _initialize_s3_fs(self, netloc: str | None):
        """The S3 client for a bucket."""
        from . import s3

        return s3.filesystem(f"{s3.PREFIX}{netloc}")


class NewFiles:
    """A table's file access for one write, which knows every file it began. PyIceberg writes several at a time, and after an error
    it names none of them, while others are still being written."""

    LONGEST_WAIT_S = 60

    def __init__(self, io):
        """Everything but new files goes straight to `io`."""
        self._io, self._begun, self._given_up, self._lock = io, {}, False, threading.Lock()
        self._left = set()                           # files that give_up() still has to delete

    def __getattr__(self, name: str):
        """What isn't about new files."""
        return getattr(self._io, name)

    def new_output(self, location: str):
        """PyIceberg asks for each file here, and then opens it with create()."""
        return _NewFile(self, self._io.new_output(location))

    def open(self, file, overwrite: bool):
        """Open a new file for writing, unless the write was given up."""
        with self._lock:
            if self._given_up:
                raise OSError("Another file of this table couldn't be written")
            self._begun[file.location] = None                      # being opened
        try:
            stream = file.create(overwrite)
        except BaseException:
            self._begun[file.location] = contextlib.nullcontext()          # nothing to wait for
            raise
        self._begun[file.location] = stream
        return stream

    def give_up(self) -> None:
        """Begin no more files, and delete each one as soon as it is no longer being written: before that, it could appear again. The
        error isn't held back for longer than LONGEST_WAIT_S. What is still being written then is deleted later, in a thread of its own,
        or when this process ends normally."""
        with self._lock:
            self._given_up = True
        self._left = set(self._begun)
        self._delete(time.monotonic() + self.LONGEST_WAIT_S)
        if self._left:
            atexit.register(self._delete_at_exit)
            threading.Thread(target=self._delete, args=(math.inf,), name="pg2lake-new-files", daemon=True).start()

    def _delete_at_exit(self) -> None:
        """Delete what is left. Python calls this after it has waited for the threads that PyIceberg writes in."""
        for location in list(self._left):
            with contextlib.suppress(Exception):
                self._io.delete(location)

    def _delete(self, ends: float) -> None:
        """Delete the files that are left as soon as their writing has ended, until time.monotonic() is `ends`."""
        while True:
            for location in list(self._left):
                stream = self._begun[location]
                if stream is not None and getattr(stream, "closed", True):
                    with contextlib.suppress(Exception):          # the error that led here is the one to show
                        self._io.delete(location)
                    self._left.discard(location)
            if not self._left or time.monotonic() > ends:
                atexit.unregister(self._delete_at_exit)
                return
            time.sleep(0.02)


class _NewFile:
    """PyIceberg's new file, which tells NewFiles when it is opened."""

    def __init__(self, files: NewFiles, file):
        """`file` is PyIceberg's own."""
        self._files, self._file = files, file

    def __getattr__(self, name: str):
        """All the rest."""
        return getattr(self._file, name)

    def __len__(self) -> int:
        """Its bytes."""
        return len(self._file)

    def create(self, overwrite: bool = False):
        """Open it for writing."""
        return self._files.open(self._file, overwrite)


def plain(uri: str) -> str:
    """file:///a/b -> /a/b; an address in S3 is returned as it is."""
    return uri.removeprefix("file://")


def let_read(con, uri: str) -> str:
    """plain(uri), after letting a DuckDB connection read it if it is in S3."""
    if is_s3(uri):
        from . import s3

        s3.attach(con, uri)
    return plain(uri)


def sizes(tbl, paths) -> dict[str, int | None]:
    """{path: bytes} for these plain paths of a table's files; None for a file that is gone. In S3, one listing of the
    table's folder instead of a request per file."""
    if is_s3(tbl.location()):
        there = listing(tbl.location())
        return {p: there.get(p) for p in paths}
    return {p: Path(p).stat().st_size if Path(p).exists() else None for p in paths}


def listing(folder: str) -> dict[str, int]:
    """{plain path: bytes} of every file below a folder; {} if it doesn't exist."""
    if is_s3(folder):
        from . import s3

        return {f"{folder}/{name}": size for name, size in s3.files(folder).items()}
    root = Path(plain(folder))
    return {str(p): p.stat().st_size for p in root.rglob("*") if p.is_file()} if root.exists() else {}


def remove(folder: str, paths) -> None:
    """Delete these plain paths, all below `folder`."""
    if is_s3(folder):
        from . import s3

        s3.delete(folder, [p.removeprefix(f"{folder}/") for p in paths])
    else:
        for p in paths:
            Path(p).unlink()


def remove_table(location: str) -> None:
    """Delete a table's own files in S3: data/ and metadata/. Anything else in its folder stays."""
    from . import s3

    for part in ("data", "metadata"):
        s3.delete_folder(f"{location}/{part}")
    if not s3.files(location):
        s3.delete_folder(location)          # the empty entry pyarrow leaves
