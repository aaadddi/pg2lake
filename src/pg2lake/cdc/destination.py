"""Where replicated tables are written: a folder the user chooses, by default the project's warehouse folder.

Each table gets <folder>/<schema>/<table>/ with its data and Iceberg metadata. The catalog, the snapshot
records and the change log stay in the project's warehouse folder.
"""

from pathlib import Path

from pyiceberg.exceptions import NoSuchTableError

from .. import folders
from ..config import Settings
from ..lakehouse import get_catalog


def resolve_folder(settings: Settings, text: str) -> Path:
    """The folder a user typed, by default the project's warehouse. Raises ValueError if it can't be used."""
    return folders.resolve_folder(settings, text, default=settings.warehouse)


def table_folder(settings: Settings, folder: Path, table: str) -> Path:
    """Where one table's data and metadata go."""
    return folder / settings.namespace / table


def staging_folder(settings: Settings, folder: Path, table: str) -> Path:
    """Where the first snapshot's files are written before the table is created. On the same disk as the table,
    so they can be moved into place at once."""
    return folder / settings.namespace / f".{table}.cdc-snapshot"


def check_unused(settings: Settings, folder: Path, tables: list[str]) -> None:
    """Refuse a folder that already has files where a table would go. They may belong to another project, and
    cleaning up after a snapshot deletes files the table doesn't use. The table's own earlier version is fine."""
    catalog = get_catalog(settings)
    for table in tables:
        target = table_folder(settings, folder, table)
        identifier = (settings.namespace, table)
        try:
            if Path(catalog.load_table(identifier).location().removeprefix("file://")) == target:
                continue
        except (NoSuchTableError, FileNotFoundError):       # no earlier version, or its files are gone
            pass
        if folders.holds_files(target):
            raise ValueError(f"{target} already has files that don't belong to this project. Choose another folder.")
