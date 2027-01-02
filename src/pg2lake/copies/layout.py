"""The layout of a Parquet copy: file size, partitions and sorting, and where a conversion takes it from.

Table maintenance repairs the layout of the Iceberg table, not of the Parquet copy it was made from. A new conversion replaces
both, so it writes the repaired layout itself: `choose` takes it from the table. That conversion is marked with REPAIRED
in its options, which is how the ones after it know that the layout came from a repair. What the user asks for wins.
"""

from dataclasses import dataclass

from ..connection.config import Settings
from . import catalog

DEFAULT_FILE_SIZE = "256MB"
DEFAULT_TRANSFORM = "month"
NONE = "none"                       # what a user types for no partitions, or no sorting
REPAIRED = "repaired_layout"        # the mark in Conversion.options


@dataclass
class Layout:
    """How the files of a copy are laid out. `repaired` means that some of it comes from a repair, and `note` is
    what the user should know about that."""

    target_file_size: str = DEFAULT_FILE_SIZE
    partition_by: str | None = None
    transform: str = DEFAULT_TRANSFORM
    sort_by: list[str] | None = None
    repaired: bool = False
    note: str = ""

    def describe(self) -> str:
        """In a few words, such as "year(day), sorted by id"."""
        parts = f"{self.transform}({self.partition_by})" if self.partition_by else "no partitions"
        return f"{parts}, {'sorted by ' + ', '.join(self.sort_by) if self.sort_by else 'not sorted'}"


def of_table(tbl) -> Layout | None:
    """The layout of an Iceberg table. None if a conversion can't write it, such as partitions on two columns."""
    from pyiceberg.transforms import VoidTransform

    from ..maintenance.health import DEFAULT_TARGET_FILE
    from .export import TRANSFORMS

    schema = tbl.schema()
    parts = [(schema.find_column_name(f.source_id), str(f.transform)) for f in tbl.spec().fields
             if not isinstance(f.transform, VoidTransform)]                     # a field that was removed
    if len(parts) > 1 or any(transform not in TRANSFORMS for _, transform in parts):
        return None
    column, transform = parts[0] if parts else (None, DEFAULT_TRANSFORM)
    size = int(tbl.properties.get("write.target-file-size-bytes", DEFAULT_TARGET_FILE))
    return Layout(f"{size // 1024**2}MB" if size % 1024**2 == 0 else f"{size}B", column, transform,
                  [schema.find_column_name(f.source_id) for f in tbl.sort_order().fields] or None, repaired=True)


def of_conversion(c: catalog.Conversion) -> Layout:
    """The layout a copy was written with."""
    o = c.options
    return Layout(o["target_file_size"], o["partition_by"], o["transform"] or DEFAULT_TRANSFORM, o["sort_by"],
                  repaired=bool(o.get(REPAIRED)))


def of_repair(settings: Settings, table: str) -> Layout | None:
    """The layout table maintenance gave this table, if the next conversion should keep it. None if there was no repair."""
    from .tableformats import repaired_table

    if tbl := repaired_table(settings, table):
        return of_table(tbl)
    before = catalog.latest(settings.warehouse, table, "parquet")
    return of_conversion(before[0]) if before and before[0].options.get(REPAIRED) else None


def sort_columns(text: str, columns) -> list[str] | None:
    """What a user typed as "a, b", without columns this table doesn't have. "none" is kept: it is a choice too."""
    typed = [c.strip() for c in text.split(",")]
    return [NONE] if typed == [NONE] else [c for c in typed if c in columns] or None


def _cannot_keep(repair: Layout, types: dict[str, str]) -> str:
    """Why the source's columns don't allow the repaired layout; empty if they do."""
    from .export import PART_COL

    if repair.partition_by and PART_COL in {c.lower() for c in types}:       # DuckDB ignores case in names
        return f"the source has a column {PART_COL}, the name pg2lake uses for the folders of partitions"
    if gone := [c for c in dict.fromkeys([repair.partition_by, *(repair.sort_by or [])]) if c and c not in types]:
        return f"the source has no column {', '.join(gone)} any more"
    if repair.partition_by and repair.transform != "identity":
        kind = types[repair.partition_by]
        if not kind.lower().startswith(("date", "timestamp")):
            return f"{repair.partition_by} is {kind} now, which has no {repair.transform}"
    return ""


def choose(settings: Settings, table: str, types: dict[str, str], target_file_size: str | None = None,
           partition_by: str | None = None, transform: str | None = None, sort_by: list[str] | None = None) -> Layout:
    """The layout for a conversion of a table with these columns ({name: type in the source}). Without a choice of partitions
    or sorting, the copy gets the repaired layout, if there is one. Such a choice replaces that layout completely, so
    that it means the same with and without a repair."""
    repair = of_repair(settings, table)
    part = None if partition_by == NONE and NONE not in types else partition_by
    order = None if sort_by == [NONE] and NONE not in types else sort_by
    own = Layout(target_file_size or DEFAULT_FILE_SIZE, part, transform or DEFAULT_TRANSFORM, order)
    if not repair:
        return own
    if partition_by or sort_by:
        if own.describe() != repair.describe():
            own.note = f"replaces the repaired layout ({repair.describe()}) by {own.describe()}"
        return own
    if why := _cannot_keep(repair, types):
        own.note = f"can't keep the repaired layout ({repair.describe()}): {why}"
        return own
    repair.target_file_size = target_file_size or repair.target_file_size
    repair.note = f"keeps the repaired layout: {repair.describe()}"
    return repair
