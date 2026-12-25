"""Where converted copies are written: <folder>/<format>/<table>, in a folder the user chooses.

The default is the project's out folder. The list of copies stays in the project's warehouse folder.
"""

from pathlib import Path

from . import catalog, formats
from .config import Settings
from .folders import holds_files, resolve_folder


def choose_folder(settings: Settings, table: str, fmt: str, text: str = "") -> Path:
    """The folder for one copy. Without a choice, a copy stays in the folder chosen for it earlier."""
    if not text.strip():
        earlier = catalog.latest(settings.warehouse, table, fmt)
        text = earlier[0].options.get("folder", "") if earlier else ""
    return resolve_folder(settings, text, default=settings.out_dir)


def last_folder(settings: Settings) -> Path:
    """The folder of the most recent conversion, to suggest for the next one."""
    newest = max(catalog.latest(settings.warehouse), key=lambda c: c.id, default=None)
    return Path((newest and newest.options.get("folder")) or settings.out_dir)


def check_unused(settings: Settings, folder: Path, table: str, fmt: str) -> None:
    """Refuse a place that has files this project didn't write: converting replaces everything there."""
    if folder == settings.out_dir:
        return
    target = formats.location(folder, fmt, table)
    written_here = any(c.format == fmt and Path(c.location) == target
                       for c in catalog.history(settings.warehouse, table))
    if not written_here and holds_files(target):
        raise ValueError(f"{target} already has files that don't belong to this project. Choose another folder.")


def missing_copies(settings: Settings) -> dict[str, list[str]]:
    """Chosen folders whose copies can't be found, such as on a disk that isn't connected -> their tables."""
    found: dict[str, set[str]] = {}
    for c in catalog.latest(settings.warehouse):
        if c.options.get("folder") and not Path(c.location).exists():
            found.setdefault(c.options["folder"], set()).add(c.source_table)
    return {folder: sorted(tables) for folder, tables in found.items()}
