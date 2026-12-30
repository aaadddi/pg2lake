"""Where replicated tables are written: <folder>/<schema>/<table>, in a folder the user chooses, on this computer or in
S3. The default is the replication's warehouse folder (connection/workspaces.py).

Only the tables' own files go there. The list of tables, the change log and the saved plan stay in the warehouse. A
folder on this computer is a Path; one in S3 is the text "s3://bucket/folder".
"""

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


MARK = ".pg2lake-unfinished"


def saved_folder(settings: Settings, text: str) -> Path | str:
    """The folder of a saved plan. Plans from before folders could be chosen don't name one."""
    return text if is_s3(text) else Path(text or settings.warehouse)


def table_folder(settings: Settings, folder: Path | str, table: str) -> Path | str:
    """Where one table's data and metadata go."""
    return f"{folder}/{settings.namespace}/{table}" if is_s3(folder) else folder / settings.namespace / table


def staging_folder(settings: Settings, folder: Path | str, table: str) -> Path:
    """Where the first snapshot's files are written before the table is created: on the same disk as the table, so
    they can be moved into place at once. For a table in S3, in the warehouse."""
    root = settings.warehouse if is_s3(folder) else folder
    return root / settings.namespace / f".{table}.cdc-snapshot"


def s3_staging(settings: Settings, folder: str, table: str) -> str:
    """Where the first snapshot's files are uploaded to before an earlier table is replaced."""
    return f"{folder}/{settings.namespace}/.{table}.cdc-snapshot"


def prepare(folder: Path | str) -> None:
    """Prove that files can be written in the folder. Creates it on this computer."""
    if is_s3(folder):
        s3.check_writable(folder)
    else:
        folders.create_folder(folder)


def check_unused(settings: Settings, folder: Path | str, tables: list[str]) -> None:
    """Refuse a folder that already has files where a table would go. They may belong to another project, and
    cleaning up after a snapshot deletes files the table doesn't use. The table's own earlier version is fine."""
    catalog = get_catalog(settings)
    for table in tables:
        if is_s3(folder) and (bad := sorted(set(table) & set(folders.UNSAFE_CHARACTERS))):
            raise ValueError(f"Can't replicate {table!r} to S3: its name becomes a folder, which can't contain {' '.join(bad)}")
        target = table_folder(settings, folder, table)
        try:
            if iceberg_files.plain(catalog.load_table((settings.namespace, table)).location()) == str(target):
                continue
        except (NoSuchTableError, FileNotFoundError):       # no earlier version, or its files are gone
            pass
        for other in workspaces.every(settings).values():
            if str(target) in {iceberg_files.plain(place).rpartition("/metadata/")[0] for _, place in versions(other)}:
                raise ValueError(f"{target} holds the copy that the replication {workspaces.name_of(other)} made. Choose "
                                 "another folder.")
        if s3.files(target) if is_s3(target) else folders.holds_files(target):
            raise ValueError(f"{target} already has files that this project doesn't use. Choose another folder.")


def mark(settings: Settings, folder: Path | str, table: str, owner: str) -> None:
    """Say in a table's folder that this plan (`owner`, state.Pipeline.mark) is filling it, before anything there is touched. If it is
    killed, others see that the folder is in use, and only this plan may clean it up. Until then the folder can be empty, and
    another project may have taken it since the plan was made: so it is checked again."""
    check_unused(settings, folder, [table])
    target = table_folder(settings, folder, table)
    if is_s3(target):
        s3.write(f"{target}/{MARK}", owner.encode())
    else:
        target.mkdir(parents=True, exist_ok=True)
        (target / MARK).write_text(owner)


def is_marked(settings: Settings, folder: Path | str, table: str, owner: str) -> bool:
    """Was this plan filling the table's folder?"""
    target = table_folder(settings, folder, table)
    if is_s3(target):
        return s3.exists(f"{target}/{MARK}") and s3.read(f"{target}/{MARK}") == owner.encode()
    return (target / MARK).is_file() and (target / MARK).read_text() == owner


def unmark(settings: Settings, folder: Path | str, table: str) -> None:
    """The table is complete, or its folder is cleaned up."""
    target = table_folder(settings, folder, table)
    if not is_s3(target):
        (target / MARK).unlink(missing_ok=True)
        return
    s3.delete(target, [MARK])
    if not s3.files(target):
        s3.delete_folder(target)            # the empty entry pyarrow leaves
