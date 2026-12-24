"""Where replicated tables are written: a folder the user chooses, by default the project's warehouse folder.

Each table gets <folder>/<schema>/<table>/ with its data and Iceberg metadata. The catalog, the snapshot
records and the change log stay in the project's warehouse folder.
"""

import os
import tempfile
from pathlib import Path

from pyiceberg.exceptions import NoSuchTableError

from ..config import Settings
from ..lakehouse import get_catalog

# These have a special meaning in file patterns or URLs for DuckDB, ClickHouse or PyIceberg.
UNSAFE_CHARACTERS = "*?[]{}'\"\\#%"


def resolve_folder(settings: Settings, text: str) -> Path:
    """The folder a user typed, as an absolute path; empty means the default. Raises ValueError with the reason
    if tables can't be written there. Creates nothing."""
    text = text.strip()
    if not text:
        return settings.warehouse
    folder = Path(text).expanduser()
    if not folder.is_absolute():
        raise ValueError("Use a full path, such as /Users/me/lake or ~/lake")
    if bad := sorted(set(text) & set(UNSAFE_CHARACTERS)):
        raise ValueError(f"The path can't contain {' '.join(bad)}")
    folder = folder.resolve()
    if folder == settings.warehouse:
        return folder
    for own in (settings.warehouse, settings.out_dir):
        if folder.is_relative_to(own):
            raise ValueError(f"{own} is managed by pg2lake: choose a folder outside it")
    existing = next(parent for parent in (folder, *folder.parents) if parent.exists())
    if not existing.is_dir():
        raise ValueError(f"{existing} is a file, not a folder")
    if not os.access(existing, os.W_OK | os.X_OK):
        raise ValueError(f"pg2lake may not write in {existing}")
    return folder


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
        if target.exists() and (not target.is_dir() or any(p.is_file() for p in target.rglob("*"))):
            raise ValueError(f"{target} already has files that don't belong to this project. Choose another folder.")


def create_folder(folder: Path) -> None:
    """Create the folder and prove that files can be written in it."""
    try:
        folder.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryFile(dir=folder):
            pass
    except OSError as error:
        raise ValueError(f"Can't write in {folder}: {error.strerror}") from None
