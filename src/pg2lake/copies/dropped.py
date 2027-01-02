"""Deletes the copies in file formats pg2lake no longer has: ORC, Avro, Vortex, Lance and Arrow IPC (issue 114).

  clean(settings)         those on this computer, when a project is opened
  clean_s3(settings)      those in S3, once the user does something there: pg2lake doesn't contact S3 before that
  waiting_in_s3(settings) how many of those are left

Only files that pg2lake wrote are deleted: the catalog has the size of each. If a size is different, another program changed the
copy, and all its files stay, and the message says where they are. A copy's records go with it, so each is dealt with once. A copy that can't be
reached, such as on a disk that isn't connected, keeps its records and is tried again the next time.
"""

import logging
import sqlite3
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

from ..connection import workspaces
from ..connection.config import Settings
from ..formatting import counted, human
from . import catalog, formats

# The folders of a Lance dataset that hold its metadata.
LANCE_METADATA = ("_versions", "_transactions", "_indices")
_unseen: dict[str, list[str]] = {}        # {warehouse: messages}
log = logging.getLogger("pg2lake")        # without any set-up, Python shows a warning on stderr


@dataclass
class Cleaned:
    """What a clean-up did."""
    deleted: int = 0                                     # copies
    bytes: int = 0
    kept: list[str] = field(default_factory=list)        # folders with files that pg2lake didn't write, or not like this
    problems: list[str] = field(default_factory=list)    # why a copy couldn't be deleted now; it is tried again

    def result(self) -> str:
        """What was deleted and what stays, in one or two sentences; empty if neither. Said once: the records are gone."""
        said = []
        if self.deleted:
            said.append(f"Deleted {counted(self.deleted, 'old copy', 'old copies')} ({human(self.bytes)}) in formats pg2lake no longer has: "
                        f"{', '.join(formats.DROPPED.values())}.")
        if self.kept:
            said.append(f"Left in place, because there are files that pg2lake didn't write or that were changed since: {', '.join(self.kept)}. "
                        "pg2lake no longer uses them.")
        return " ".join(said)

    def message(self) -> str:
        """The result, and what went wrong; empty if there is nothing to say."""
        problems = (f"Some old copies couldn't be deleted now, and pg2lake will try again: {'; '.join(dict.fromkeys(self.problems))}."
                    if self.problems else "")
        return " ".join(filter(None, [self.result(), problems]))

    def tell(self) -> None:
        """Say it on stderr, for the command line and Python."""
        if said := self.message():
            log.warning(said)


def _ours(c: catalog.Conversion, files: dict[str, int]) -> list[str] | None:
    """Which of `files` ({path in the copy's folder: bytes}) are the copy's. None if another program changed the copy. Files may
    be missing: an earlier clean-up may have been interrupted."""
    ending = f".{c.format}"
    if recorded := c.options.get("files"):                # a copy in S3: every file is known by name
        mine = [name for name in files if name in recorded]
        changed = any(files[name] != recorded[name] for name in mine)
        return None if changed or (c.format == "lance" and len(mine) < len(files)) else mine
    if c.format == "lance":
        data = [n for n in files if n.startswith("data/") and n.endswith(ending)]
        metadata = [n for n in files if n.split("/")[0] in LANCE_METADATA]
        found, recorded = (len(metadata), sum(files[n] for n in metadata)), (c.metadata_files, c.metadata_bytes)
        # Data goes first, so an interrupted clean-up leaves less metadata only once there is no data.
        if found != recorded if data else found[0] > recorded[0] or found[1] > recorded[1]:
            return None
    else:
        data, metadata = [n for n in files if "/" not in n and n.endswith(ending)], []
    if Counter(files[n] for n in data) - Counter(c.file_sizes):
        return None
    return data + metadata


def _all(settings: Settings, in_s3: bool) -> list[catalog.Conversion]:
    """The newest record of each place that holds, or held, a copy in a dropped format."""
    places = {c.location: c for c in catalog.dropped(settings.warehouse, list(formats.DROPPED))}
    return [c for c in places.values() if catalog.is_s3(c.location) == in_s3]


def _folder_away(c: catalog.Conversion) -> bool:
    """Whether the folder that holds <format>/<table> can't be found, such as on a disk that isn't connected."""
    return not Path(c.location).parents[1].exists()


def clean(settings: Settings) -> Cleaned:
    """Delete the old copies on this computer. Never raises because of one of them. Cheap when there are none."""
    settings, done = workspaces.project(settings), Cleaned()
    for c in _all(settings, in_s3=False):
        root = Path(c.location)
        try:
            if _folder_away(c):
                continue
            if root.is_symlink() or root.parent.is_symlink():    # pg2lake makes no links: what it points to isn't ours
                done.kept.append(c.location)
                _forget(settings, c, done)
                continue
            files = {p.relative_to(root).as_posix(): p.stat().st_size for p in root.rglob("*")
                     if p.is_file() and not p.is_symlink() and p.name != ".DS_Store"} if root.is_dir() else {}
            mine = _ours(c, files)
            for name in mine or []:
                (root / name).unlink(missing_ok=True)
            if mine is not None:
                _remove_empty(root)
        except OSError as error:
            done.problems.append(f"{root}: {error.strerror or error}")
            continue
        _count(done, c, files, mine)
        _forget(settings, c, done)
    return done


def _forget(settings: Settings, c: catalog.Conversion, done: Cleaned) -> None:
    """Remove a copy's records. If the catalog can't be written, they stay, and the copy is looked at again the next time."""
    try:
        catalog.forget(settings.warehouse, c.format, c.location)
    except sqlite3.Error as error:
        done.problems.append(f"{settings.warehouse / 'pg2lake.db'}: {error}")


def _remove_empty(root: Path) -> None:
    """Remove the copy's folder, and the one of its format above it, as far as nothing else is in them."""
    if not root.is_dir() or root.is_symlink():
        return
    folders = sorted((p for p in root.rglob("*") if p.is_dir() and not p.is_symlink()), reverse=True)
    for folder in [*folders, root, *([root.parent] if root.parent.name in formats.DROPPED else [])]:
        if {p.name for p in folder.iterdir()} <= {".DS_Store"}:       # the Mac's Finder makes one in every folder it shows
            (folder / ".DS_Store").unlink(missing_ok=True)
            folder.rmdir()


def _count(done: Cleaned, c: catalog.Conversion, files: dict[str, int], mine: list[str] | None) -> None:
    """Add what happened to one copy."""
    if mine is None or len(mine) < len(files):
        done.kept.append(c.location)
    if mine:
        done.deleted += 1
        done.bytes += sum(files[name] for name in mine)


def waiting_in_s3(settings: Settings) -> int:
    """Old copies in S3 that are still to be deleted. Only reads pg2lake's own records."""
    return len(_all(workspaces.project(settings), in_s3=True))


def clean_s3(settings: Settings) -> Cleaned:
    """Delete the old copies in S3. Call it where the user is using S3 anyway. Never raises because S3 refuses: that must not stop
    what the user is doing."""
    from ..storage import s3

    settings, done = workspaces.project(settings), Cleaned()
    for c in _all(settings, in_s3=True):
        try:
            files = s3.files(c.location)
            mine = _ours(c, files)
            if mine:
                s3.delete(c.location, mine)               # not the folder: another program may just have written to it
        except Exception as error:
            if why := s3.explain(error):
                done.problems.append(why)
                continue
            raise
        _count(done, c, files, mine)
        _forget(settings, c, done)
    done.tell()
    if done.message():
        _unseen.setdefault(str(settings.warehouse), []).append(done.message())
    return done


def take_unseen(settings: Settings) -> str:
    """What clean_s3 said since the last call, for the interface: there, it runs in the middle of something else."""
    return " ".join(dict.fromkeys(_unseen.pop(str(workspaces.project(settings).warehouse), [])))
