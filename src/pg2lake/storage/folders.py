"""Checks for folders that a user chooses to keep copies in (used by Convert and by replication)."""

import os
import tempfile
from pathlib import Path

from ..connection import workspaces
from ..connection.config import Settings
from ..copies import catalog, lakehouse

# These have a special meaning in file patterns or URLs for DuckDB, ClickHouse or PyIceberg. A folder with "=" in
# its name would be read as a partition, which adds a column to the table.
UNSAFE_CHARACTERS = "*?[]{}'\"\\#%="


def resolve(settings: Settings, text: str, default: Path) -> Path | str:
    """The folder a user typed: a Path on this computer, or "s3://bucket/folder". ValueError with the reason if copies
    can't be written there. Creates nothing, and doesn't connect to S3."""
    if not catalog.is_s3(text.strip()):
        return resolve_folder(settings, text, default)
    from . import s3

    folder = s3.clean(text)
    for own in _managed_in_s3(settings):
        if f"{folder}/".startswith(f"{own}/"):
            raise ValueError(f"{own} is managed by pg2lake: choose a folder outside it")
    return folder


def resolve_folder(settings: Settings, text: str, default: Path) -> Path:
    """The folder on this computer a user typed, as an absolute path; empty means the default. Raises ValueError with the reason
    if copies can't be written there. Creates nothing."""
    text = text.strip()
    if not text:
        return default
    folder = Path(text).expanduser()
    if not folder.is_absolute():
        raise ValueError("Use a full path, such as /Users/me/lake or ~/lake, or s3://bucket/folder")
    if bad := sorted(set(text) & set(UNSAFE_CHARACTERS)):
        raise ValueError(f"The path can't contain {' '.join(bad)}")
    folder = folder.resolve()
    if folder == default:
        return folder
    for own in _managed_folders(settings):
        if folder.is_relative_to(own):
            raise ValueError(f"{own} is managed by pg2lake: choose a folder outside it")
    existing = next(parent for parent in (folder, *folder.parents) if parent.exists())
    if not existing.is_dir():
        raise ValueError(f"{existing} is a file, not a folder")
    if not os.access(existing, os.W_OK | os.X_OK):
        raise ValueError(f"pg2lake may not write in {existing}")
    return folder


def _managed_folders(settings: Settings) -> list[Path]:
    """Folders whose content pg2lake replaces or cleans up, so nothing else may be put inside them: the
    project's own, and those of single copies and Iceberg tables elsewhere."""
    project = workspaces.project(settings)
    copies = [Path(c.location) for c in catalog.latest(project.warehouse) if not catalog.is_s3(c.location)]
    tables = [Path(location.removeprefix("file://")).parent.parent for _, _, location in lakehouse.every_version(settings)
              if not catalog.is_s3(location)]
    return [project.warehouse, project.out_dir, *copies, *tables]


def _managed_in_s3(settings: Settings) -> list[str]:
    """The same in S3: the folders of single copies and Iceberg tables."""
    return [c.location for c in catalog.latest(workspaces.project(settings).warehouse) if catalog.is_s3(c.location)] + [
        location.rpartition("/metadata/")[0] for _, _, location in lakehouse.every_version(settings) if catalog.is_s3(location)]


def holds_files(path: Path, besides: str = "") -> bool:
    """Whether there is a file at this path or anywhere below it, other than the one called `besides`. Empty folders don't count."""
    return path.exists() and (not path.is_dir() or any(p.is_file() and p != path / besides for p in path.rglob("*")))


def create_folder(folder: Path) -> None:
    """Create the folder and prove that files can be written in it."""
    try:
        folder.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryFile(dir=folder):
            pass
    except OSError as error:
        raise ValueError(f"Can't write in {folder}: {error.strerror}") from None
