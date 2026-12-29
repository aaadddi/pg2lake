"""The part of MySQL's binlog that was saved on this computer and not applied yet: files in a folder, called the spool.

MySQL deletes its log by age, read or not, so collector.py saves the changes of the replicated tables here at once.

A file has records: a kind, a length, a checksum, and the content. The first is a HEAD, then come EVENTs as MySQL sent them (or a
note instead, see cascades.py), and
after each transaction an END with its places in the binlog. So where to go on is always known from the data itself: at the
last END. Whatever follows it was cut short, and is read from MySQL again.
"""

import json
import os
import shutil
import struct
import sys
import zlib
from dataclasses import asdict, dataclass
from pathlib import Path

HEAD, EVENT, END = b"H", b"E", b"C"
FILE_BYTES = 64 << 20                        # then a new file is begun, so that applied ones can be deleted
_RECORD = struct.Struct("<cII")
_END = struct.Struct("<QQQQI")


class WriteFailed(Exception):
    """This computer can't save the log now. The reason is an OSError, in __cause__."""


@dataclass(frozen=True)
class Head:
    """What the places in a file belong to.

    previous    where the file before it ended
    start       where this one begins: the same place, or the start of the next binlog file
    created     when MySQL began that binlog file. If the numbering starts again, a file with the same number is another one
    description MySQL's own description of that binlog file (hexadecimal), which is needed to read its events
    """
    server: str
    log_name: str
    previous: int
    start: int
    created: int
    description: str


@dataclass(frozen=True)
class End:
    """The end of a transaction, or of a stretch of the log without changes to the replicated tables.

    previous    where the last one ended
    commit      where its commit starts. A copy at position `end` has it, one at `commit` hasn't
    end         where it ends
    resume      where MySQL can be asked to go on: `end`, or an earlier place if that is beyond 4 GB in its file
    time        when it was committed, in seconds since 1970
    """
    previous: int
    commit: int
    end: int
    resume: int
    time: int


# ---------------------------------------------------------------- reading

def files(folder: Path) -> list[Path]:
    """The files in the order of the log."""
    return sorted(folder.glob("*.binlog"))


def size(folder: Path) -> int:
    """Bytes on disk."""
    total = 0
    for path in files(folder):
        try:
            total += path.stat().st_size
        except FileNotFoundError:                    # just applied
            pass
    return total


def _records(file):
    """(kind, content, where the record ends) from an open file, up to the first one that isn't complete and right."""
    while len(top := file.read(_RECORD.size)) == _RECORD.size:
        kind, length, checksum = _RECORD.unpack(top)
        if kind not in (HEAD, EVENT, END):
            return
        content = file.read(length)
        if len(content) != length or zlib.crc32(content, zlib.crc32(kind)) != checksum:
            return
        yield kind, content, file.tell()


def _ends(path: Path, file):
    """(End, where the record ends) for each, without reading or checking the events. ValueError if an End is damaged."""
    total = os.fstat(file.fileno()).st_size
    while len(top := file.read(_RECORD.size)) == _RECORD.size:
        kind, length, checksum = _RECORD.unpack(top)
        if kind not in (HEAD, EVENT, END) or file.tell() + length > total:
            return
        if kind == END:
            content = file.read(length)
            if zlib.crc32(content, zlib.crc32(kind)) != checksum:
                raise ValueError(f"{path} is damaged")
            yield End(*_END.unpack(content)), file.tell()
        else:
            file.seek(length, os.SEEK_CUR)


def transactions(folder: Path, after: int, until: int | None = None):
    """(Head, End, its events) for each complete one that ends after `after`, and not after `until`. The events are read while going
    through them, so a large transaction is never in memory as a whole. ValueError if a file is damaged, or if what is there ends
    before `until` or begins after `after`: the collector said that it had saved everything up to there."""
    found, reached, last = files(folder), after, None                # last: where the one before ended
    for path, following in zip(found, [*found[1:], None]):
        if following and int(following.stem) <= after:
            continue
        if until is not None and reached >= until:   # not by the next file's name: something could be missing before it
            return
        with path.open("rb") as places, path.open("rb") as file:
            _, content, begin = next(_records(file), (None, None, None))
            if content is None:
                raise ValueError(f"{path} is damaged")
            head = Head(**json.loads(content))
            if head.previous > after if last is None else head.previous != last:
                raise ValueError(f"The saved log in {folder} is damaged: a part before {path.name} is missing")
            reached, last = max(reached, head.start), head.start
            for end, stop in _ends(path, places):
                if end.previous != last:             # a damaged length can lead past an END, to a later one that is intact
                    raise ValueError(f"{path} is damaged")
                last = end.end
                if until is not None and end.end > until:
                    return
                if end.end > after:
                    file.seek(begin)
                    yield head, end, _events(path, file, stop)
                begin, reached = stop, max(reached, end.end)
    if until is not None and reached < until:
        raise ValueError(f"The saved log in {folder} is damaged: a part at the end is missing")


def _events(path: Path, file, stop: int):
    """The events up to the END that ends at `stop`."""
    for kind, content, at in _records(file):
        if at == stop:
            return
        yield content
    raise ValueError(f"{path} is damaged")


# ---------------------------------------------------------------- writing

class Spool:
    """The folder, open for adding to it. Only one at a time.

    position, resume   everything before `position` was read. `resume`: see End
    saved              everything before this is safely on disk
    head               of the newest file; None if there is none
    """

    def __init__(self, folder: Path, start: int):
        """Go on after the last complete transaction. `start` is what the copies hold: the log is needed from there."""
        self.folder, self._file, self._unsaved, self._cut = folder, None, False, 0
        folder.mkdir(parents=True, exist_ok=True)
        folder.chmod(0o700)                          # rows of the user's tables, readable
        self.head, self.position, self.resume = None, start, start
        self._recover(start)
        self.saved = self._last_end = self.position

    def _recover(self, start: int) -> None:
        """Read everything that is there, and remove what comes after the first thing that is wrong or missing: it can be read
        from MySQL again, and must not hide a gap."""
        found = files(self.folder)
        for number, path in enumerate(found):
            head, end, good = None, None, 0
            with path.open("rb") as file:
                for kind, content, at in _records(file):
                    if kind == HEAD:
                        head, good = Head(**json.loads(content)), at
                    elif kind == END:
                        last, end, good = end, End(*_END.unpack(content)), at
                        if end.previous != (last.end if last else head.start):
                            end, good = last, good - len(content) - _RECORD.size
                            break
            if head is None or (head.previous != self.position if self.head else head.previous > start):
                for wrong in found[number:]:
                    wrong.unlink()
                break
            self.head = head
            self.position, self.resume = (end.end, end.resume) if end else (head.start, head.start)
            if good < path.stat().st_size:
                os.truncate(path, good)
                for wrong in found[number + 1:]:
                    wrong.unlink()
                break
        if self.position < start:                    # the files were deleted: the copies are further
            for path in files(self.folder):
                path.unlink()
            self.head, self.position, self.resume = None, start, start
        elif self.head:
            newest = files(self.folder)[-1]
            self._file, self._cut = newest.open("ab"), newest.stat().st_size

    def new_file(self, head: Head) -> None:
        """Begin a file, for a new binlog file or because the last one is long enough."""
        self.flush()
        if self._file:
            self._file.close()
        path = self.folder / f"{head.start:020d}.binlog"
        with _failing():
            self._file = open(path, "wb", opener=lambda name, flags: os.open(name, flags, 0o600))
            self._cut = 0
            self._write(HEAD, json.dumps(asdict(head)).encode())
            self._cut = self._file.tell()
            _to_disk(self._file)
            _folder_to_disk(self.folder)
        self.head, self.position, self.resume = head, head.start, head.start
        self.saved = self._last_end = head.start

    def add(self, raw: bytes) -> None:
        """An event of the transaction that is being read."""
        self._write(EVENT, raw)

    def commit(self, commit: int, end: int, resume: int, when: int) -> None:
        """The transaction is complete. It counts once flush() has returned."""
        self._write(END, _END.pack(self._last_end, commit, end, resume, when))
        self._cut = self._file.tell()
        self.position, self.resume, self._last_end, self._unsaved = end, resume, end, True

    def skip(self, end: int, resume: int) -> None:
        """Everything up to here has no changes to the replicated tables."""
        self.position, self.resume = end, resume

    def discard(self) -> None:
        """Forget the transaction that is being read, on disk too."""
        if not self._file:
            return
        path = Path(self._file.name)
        try:
            self._file.close()
        except OSError:                              # the disk is full: what couldn't be written is lost anyway
            pass
        with _failing():
            os.truncate(path, min(self._cut, path.stat().st_size))
            self._file = path.open("ab")

    def flush(self, when: int = 0) -> None:
        """Make everything up to `position` survive a power cut. Not in the middle of a transaction."""
        if self.position > self._last_end:
            self.commit(self.position, self.position, self.resume, when)
        if self._unsaved:
            with _failing():
                _to_disk(self._file)
            self._unsaved, self.saved = False, self.position

    @property
    def full(self) -> bool:
        """Is it time for a new file?"""
        return self._cut >= FILE_BYTES

    def _write(self, kind: bytes, content: bytes) -> None:
        """Add a record."""
        with _failing():
            self._file.write(_RECORD.pack(kind, len(content), zlib.crc32(content, zlib.crc32(kind))))
            self._file.write(content)

    def close(self) -> None:
        """Close the file, without what isn't complete."""
        if self._file:
            self.discard()
            self._file.close()
            self._file = None


def delete_before(folder: Path, position: int) -> None:
    """Delete the files that every copy has applied. The newest stays: it says where to go on, and in which binlog."""
    found = files(folder)
    for path, following in zip(found, found[1:]):
        if int(following.stem) > position:
            break
        path.unlink()


def delete(folder: Path) -> None:
    """Delete everything."""
    shutil.rmtree(folder, ignore_errors=True)


# ---------------------------------------------------------------- the disk

class _failing:
    """Turns an OSError into WriteFailed, so it isn't taken for a lost connection."""

    def __enter__(self):
        """Used as a block."""

    def __exit__(self, kind, error, _):
        """Replace the error."""
        if isinstance(error, OSError):
            raise WriteFailed(str(error)) from error


def _to_disk(file) -> None:
    """Wait until what was written can't be lost in a power cut."""
    file.flush()
    if sys.platform == "darwin":
        import fcntl

        try:
            fcntl.fcntl(file.fileno(), fcntl.F_FULLFSYNC)          # fsync alone leaves it in the disk's own memory
            return
        except OSError:                              # not every disk can
            pass
    os.fsync(file.fileno())


def _folder_to_disk(folder: Path) -> None:
    """The same for the names of the files in a folder. Windows does it by itself."""
    if os.name == "posix":
        handle = os.open(folder, os.O_RDONLY)
        try:
            os.fsync(handle)
        finally:
            os.close(handle)
