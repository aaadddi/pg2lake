"""Where converted copies are written: <folder>/<format>/<table>, in a folder the user chooses, on this computer or in S3.

The default is the project's out folder. The list of copies stays in the project's warehouse folder. A folder in S3 is
the text "s3://bucket/folder"; one on this computer is a Path.
"""

from pathlib import Path

from ..connection.config import Settings
from ..storage import folders, s3, s3_copies
from . import catalog, formats


def resolve(settings: Settings, text: str) -> Path | str:
    """The folder a user typed; empty means the default. ValueError if copies can't go there. Creates nothing."""
    return folders.resolve(settings, text, default=settings.out_dir)


def choose_folder(settings: Settings, table: str, fmt: str, text: str = "") -> Path | str:
    """The folder for one copy. Without a choice, a copy stays in the folder chosen for it earlier."""
    if not text.strip():
        earlier = catalog.latest(settings.warehouse, table, fmt)
        text = earlier[0].options.get("folder", "") if earlier else ""
    return resolve(settings, text)


def last_folder(settings: Settings) -> Path | str:
    """The folder of the most recent conversion, to suggest for the next one. Never one in S3: that has to be asked for."""
    newest = max(catalog.latest(settings.warehouse), key=lambda c: c.id, default=None)
    folder = newest and newest.options.get("folder")
    return folder if folder and not s3.is_s3(folder) else settings.out_dir


def formats_for(folder: str, chosen: list[str]) -> tuple[list[str], list[str]]:
    """(formats that can go to this folder, formats that can't)."""
    cannot = s3_copies.UNREADABLE if s3.is_s3(folder.strip()) else {}
    return [f for f in chosen if f not in cannot], [f for f in chosen if f in cannot]


def location(folder: Path | str, fmt: str, table: str) -> Path | str:
    """Where one copy goes."""
    return s3_copies.location(folder, fmt, table) if s3.is_s3(folder) else formats.location(folder, fmt, table)


def check_unused(settings: Settings, folder: Path | str, table: str, fmt: str) -> None:
    """Refuse a place that has files this project didn't write: converting replaces everything there."""
    if folder == settings.out_dir:
        return
    target = location(folder, fmt, table)
    written_here = any(c.format == fmt and c.location == str(target)
                       for c in catalog.history(settings.warehouse, table))
    if not written_here and (s3.files(target) if s3.is_s3(target) else folders.holds_files(target)):
        raise ValueError(f"{target} already has files that don't belong to this project. Choose another folder.")


def missing_copies(settings: Settings) -> dict[str, list[str]]:
    """Chosen folders whose copies can't be found, such as on a disk that isn't connected -> their tables."""
    found: dict[str, set[str]] = {}
    for c in catalog.latest(settings.warehouse):
        if c.options.get("folder") and not s3.is_s3(c.location) and not Path(c.location).exists():
            found.setdefault(c.options["folder"], set()).add(c.source_table)
    return {folder: sorted(tables) for folder, tables in found.items()}
