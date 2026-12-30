"""Where replicated tables are written: <folder>/<schema>/<table>, in a folder the user chooses, on this computer or in
S3. The default is the replication's warehouse folder (connection/workspaces.py).

Only the tables' own files go there. The list of tables, the change log and the saved plan stay in the warehouse. A
folder on this computer is a Path; one in S3 is the text "s3://bucket/folder".
"""

import contextlib
import hashlib
from pathlib import Path

from pyiceberg.exceptions import NoSuchTableError

from ..connection import workspaces
from ..connection.config import Settings
from ..copies.catalog import is_s3
from ..copies.lakehouse import get_catalog, versions
from ..storage import folders, iceberg_files, s3


def resolve_folder(settings: Settings, text: str) -> Path | str:
    """The folder a user typed, by default the project's warehouse. Raises ValueError if it can't be used."""
    return folders.resolve(settings, text, default=settings.warehouse)


CHECKING, FILLING = "checking", "filling"         # see mark()


def saved_folder(settings: Settings, text: str) -> Path | str:
    """The folder of a saved plan. Plans from before folders could be chosen don't name one."""
    return text if is_s3(text) else Path(text or settings.warehouse)


def table_folder(settings: Settings, folder: Path | str, table: str) -> Path | str:
    """Where one table's data and metadata go."""
    return f"{folder}/{settings.namespace}/{table}" if is_s3(folder) else folder / settings.namespace / table


def _staging_name(settings: Settings, table: str) -> str:
    """Different for every replication, because several projects can copy into the same folder at the same time."""
    return f".{table}.{hashlib.sha256(str(settings.warehouse).encode()).hexdigest()[:8]}.cdc-snapshot"


def staging_folder(settings: Settings, folder: Path | str, table: str) -> Path:
    """Where the first snapshot's files are written before the table is created: on the same disk as the table, so
    they can be moved into place at once. For a table in S3, in the warehouse."""
    root = settings.warehouse if is_s3(folder) else folder
    return root / settings.namespace / _staging_name(settings, table)


def s3_staging(settings: Settings, folder: str, table: str) -> str:
    """Where the first snapshot's files are uploaded to before an earlier table is replaced."""
    return f"{folder}/{settings.namespace}/{_staging_name(settings, table)}"


def prepare(folder: Path | str) -> None:
    """Prove that files can be written in the folder. Creates it on this computer."""
    if is_s3(folder):
        s3.check_writable(folder)
    else:
        folders.create_folder(folder)


def _table_folders(settings: Settings) -> dict[str, str]:
    """{table: its folder} of every Iceberg table in the list, without looking at the files."""
    return {table: iceberg_files.plain(place).rpartition("/metadata/")[0] for table, place in versions(settings)}


def in_place(settings: Settings, folder: Path | str, table: str) -> bool:
    """Is the table of this name in the list the one in this folder, and are its files there? If they are gone, such as after a
    failure while they were deleted, another project can have taken the folder since."""
    try:
        location = get_catalog(settings).load_table((settings.namespace, table)).location()
    except (NoSuchTableError, FileNotFoundError):
        return False
    return iceberg_files.plain(location) == str(table_folder(settings, folder, table))


def check_unused(settings: Settings, folder: Path | str, tables: list[str], besides: str = "") -> None:
    """Refuse a folder that already has files where a table would go. They may belong to another project, and
    cleaning up after a snapshot deletes files the table doesn't use. The table's own earlier version is fine, and a file called
    `besides`."""
    for table in tables:
        if is_s3(folder) and (bad := sorted(set(table) & set(folders.UNSAFE_CHARACTERS))):
            raise ValueError(f"Can't replicate {table!r} to S3: its name becomes a folder, which can't contain {' '.join(bad)}")
        target = table_folder(settings, folder, table)
        if in_place(settings, folder, table):
            continue
        for other in workspaces.every(settings).values():
            if other.warehouse != settings.warehouse and str(target) in _table_folders(other).values():
                raise ValueError(f"{target} holds the copy that the replication {workspaces.name_of(other)} made. Choose "
                                 "another folder.")
        if set(s3.files(target)) - {besides} if is_s3(target) else folders.holds_files(target, besides):
            raise ValueError(f"{target} already has files that this project doesn't use. Choose another folder.")


def _mark_name(owner: str) -> str:
    """What a plan's mark is called. Every plan has a name of its own, so that none can overwrite or remove another's."""
    return f".pg2lake-unfinished-{owner}"


def _write_mark(target: Path | str, owner: str, text: str) -> None:
    """Make a plan's mark in a table's folder, or change what it says."""
    if is_s3(target):
        s3.write(f"{target}/{_mark_name(owner)}", text.encode())
    else:
        target.mkdir(parents=True, exist_ok=True)
        (target / _mark_name(owner)).write_text(text)


def mark(settings: Settings, folder: Path | str, table: str, owner: str) -> None:
    """Take a table's folder for a plan (`owner`, state.Pipeline.mark) before anything there is touched. The mark is made first, and
    then the folder is checked: of two projects that do this at the same time, at least one sees the other's mark or files and gives
    way. Only after the check does it say FILLING, which allows the plan to clean up there if it is killed."""
    target = table_folder(settings, folder, table)
    _write_mark(target, owner, CHECKING)
    try:
        check_unused(settings, folder, [table], _mark_name(owner))
    except BaseException:
        with contextlib.suppress(s3.S3Error):
            unmark(settings, folder, table, owner)
        raise
    _write_mark(target, owner, FILLING)


def mark_of(settings: Settings, folder: Path | str, table: str, owner: str) -> str | None:
    """What this plan's mark in the table's folder says: CHECKING, FILLING, or "" if it was killed while writing it. None if there is
    no mark."""
    target = table_folder(settings, folder, table)
    if is_s3(target):
        place = f"{target}/{_mark_name(owner)}"
        return s3.read(place).decode() if s3.exists(place) else None
    place = target / _mark_name(owner)
    return place.read_text() if place.is_file() else None


def unmark(settings: Settings, folder: Path | str, table: str, owner: str) -> None:
    """The table is complete, or its folder is cleaned up or someone else's. Only the mark is deleted, never the folder: another
    project may be taking it right now."""
    target = table_folder(settings, folder, table)
    if is_s3(target):
        s3.delete(target, [_mark_name(owner)])
    else:
        (target / _mark_name(owner)).unlink(missing_ok=True)
