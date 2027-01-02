"""Room on this computer's disks.

Replication stops before a disk is completely full (KEEP_FREE), because deleting old versions needs a little room itself: it
writes new metadata first. An error can still come from a full disk, as other programs use it too: `explain` recognises it.
"""

import errno
import os
import shutil
import sqlite3
from pathlib import Path

import duckdb

from ..formatting import human

KEEP_FREE = 100 << 20                # bytes that replication always leaves free
FULL = (errno.ENOSPC, errno.EDQUOT)


class NoRoom(ValueError):
    """Writing would leave less than KEEP_FREE. Nothing was written yet."""


def free(folder: Path) -> int:
    """Bytes that are free on the disk of a folder, which needn't exist yet."""
    return shutil.disk_usage(_existing(folder)).free


def short(folder: Path) -> bool:
    """Is less free there than what has to stay free?"""
    return free(folder) < KEEP_FREE


def check(needed: dict[Path, int]) -> None:
    """NoRoom unless KEEP_FREE is left after writing this many bytes into each folder. Folders can share a disk."""
    disks: dict[int, list] = {}
    for folder, size in needed.items():
        disks.setdefault(_existing(folder).stat().st_dev, [folder, 0])[1] += size
    for folder, size in disks.values():
        if (left := free(folder)) < size + KEEP_FREE:
            about = f"about {human(size)} are needed and " if size else ""
            raise NoRoom(f"There isn't enough room on the disk of {folder}: {human(left)} are free, {about}{human(KEEP_FREE)} must stay free")


def explain(error: BaseException | None, folder: Path) -> str | None:
    """What is wrong if the error, or one that led to it, means that a disk of this computer is full. None if it's about something
    else, such as the disk of the database server. `folder` is where the project's SQLite files are."""
    while error is not None:
        if isinstance(error, NoRoom):
            return str(error)
        if _is_full(error, folder):
            return "The disk is full"
        error = error.__cause__ or error.__context__
    return None


def _is_full(error: BaseException, folder: Path) -> bool:
    """Each library says it in its own way."""
    if isinstance(error, OSError):
        return error.errno in FULL
    if isinstance(error, sqlite3.Error):
        code = (getattr(error, "sqlite_errorcode", None) or 0) & 0xFF
        # Without room for its journal, SQLite says that it can't open the database.
        return code == sqlite3.SQLITE_FULL or (code == sqlite3.SQLITE_CANTOPEN and short(folder))
    # DuckDB also passes on what a database server says about its own disk, but never as a file it couldn't write or create.
    return (isinstance(error, duckdb.IOException) and any(what in str(error) for what in ("Could not write file", "Cannot open file"))
            and any(os.strerror(code) in str(error) for code in FULL))


def _existing(folder: Path) -> Path:
    """The folder, or the nearest one above it that exists."""
    return next(parent for parent in (folder, *folder.parents) if parent.exists())
