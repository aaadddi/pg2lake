"""Which small files a repair would combine with others, by name. From metadata only, like the health score.

  of_table(tbl, ...)  -> [MergeableFile]    reads what find() needs besides the facts
  find(facts, ...)    -> [MergeableFile]    pure: follows the plan that repair.plan() made

The "Small files" check counts how many files are too many. This names every small file involved, so it is usually one
more per group: 36 files that become 1 are 35 too many. A small file that stays alone in its partition isn't listed.
"""

import datetime as dt
import math
from collections import defaultdict
from dataclasses import dataclass

import numpy as np

from .health import DataFile, TableFacts
from .repair import Action

# Partition transforms of dates, coarsest first -> numpy's unit. Iceberg stores them as a number of these since 1970.
DATE_UNITS = {"year": "Y", "month": "M", "day": "D", "hour": "h"}
ORDER = list(DATE_UNITS)


@dataclass
class MergeableFile:
    """One small file, and what the plan combines it with."""

    path: str
    partition: str              # such as "2023-02"; "" in a table without partitions
    size: int
    records: int
    merged_with: str
    added: float | None = None  # when it was added; only read if the partitions have no dates to sort by


def _as_date(value, transform: str):
    """A partition value as a numpy date in the transform's unit, or None if it isn't a date."""
    if value is None:
        return None
    if isinstance(value, dt.date):                                # day, or identity of a date or timestamp
        if isinstance(value, dt.datetime) and value.tzinfo:
            value = value.astimezone(dt.UTC).replace(tzinfo=None)
        return np.datetime64(value, DATE_UNITS.get(transform, "s" if isinstance(value, dt.datetime) else "D"))
    return np.datetime64(value, DATE_UNITS[transform]) if transform in DATE_UNITS else None


def _label(value, transform: str) -> str:
    """A partition value as people write it: 2023, 2023-02, 2023-02-05, 2023-02-05 07:00."""
    if value is None:
        return "no value"
    date = _as_date(value, transform)
    if date is None:
        return str(value)
    return str(date).replace("T", " ") + (":00" if transform == "hour" else "")


def _value_after(file: DataFile, fields: dict[str, tuple[str, str]], column: str, transform: str) -> str | None:
    """The partition of the rewritten table that a file's rows go to, for one of its fields. None if it has no value.

    The file may have been written with a finer transform of the same column, such as month when the new one is year.
    """
    values = dict(file.partition)
    for name, (of_column, had) in fields.items():
        value = values.get(name)
        if of_column != column or value is None:
            continue
        if had == transform:
            return _label(value, transform)
        if had in DATE_UNITS and transform in DATE_UNITS and ORDER.index(had) > ORDER.index(transform):
            return _label(_as_date(value, had).astype(f"datetime64[{DATE_UNITS[transform]}]").astype(int).item(), transform)
    return None


def _date_of(file: DataFile, fields: dict[str, tuple[str, str]]):
    """The first date in a file's partition, to sort by. None if there is none."""
    values = dict(file.partition)
    dates = (_as_date(values.get(name), transform) for name, (_, transform) in fields.items())
    return next((d for d in dates if d is not None), None)


def _partition_label(file: DataFile, fields: dict[str, tuple[str, str]]) -> str:
    """A file's own partition. Fields without a value are left out, unless there is nothing else."""
    values = dict(file.partition)
    if not values:
        return ""
    known = [_label(values[name], transform) for name, (_, transform) in fields.items() if values.get(name) is not None]
    return ", ".join(known) or "no value"


def find(facts: TableFacts, actions: list[Action], small: int, fields: dict[str, tuple[str, str]],
         added: dict[str, tuple[int, float | None]] | None = None) -> list[MergeableFile]:
    """The small files that the plan combines with others, oldest first.

    `fields` has the table's partition fields: name -> (column, transform). `added` has, per path, the number of the commit
    that added the file and its time. It decides the order where partitions have no dates.
    """
    rewrite = next((a for a in actions if a.kind == "rewrite"), None)
    if rewrite is None:
        return []
    new = rewrite.params.get("partition")
    after = facts.partition_fields if new is None else [(new["column"], new["to"])] if new["to"] else []

    groups: dict[tuple, list[DataFile]] = defaultdict(list)       # what ends up in one partition of the rewritten table
    for f in facts.data_files:
        groups[tuple(_value_after(f, fields, column, transform) for column, transform in after)].append(f)

    result = []
    for key, files in groups.items():
        needed = max(1, math.ceil(sum(f.size for f in files) / rewrite.params["target_file_size"]))
        if len(files) <= needed:
            continue
        others = f"the other files of {', '.join(v or 'no value' for v in key)}" if after else "all other files"
        result += [(f, others) for f in files if f.size < small]

    added = added or {}

    def by_date(item) -> tuple:
        """Oldest date first, files without one last, then the order in which they were added."""
        date = _date_of(item[0], fields)
        when = (1, 0) if date is None else (0, int(date.astype("datetime64[s]").astype(int)))
        return *when, added.get(item[0].path, (0, None))[0], item[0].path

    return [MergeableFile(f.path, _partition_label(f, fields), f.size, f.records, others, added.get(f.path, (0, None))[1])
            for f, others in sorted(result, key=by_date)]


def _added(tbl) -> dict[str, tuple[int, float | None]]:
    """Path -> (number of the commit that added the file, its time). The time is None once that snapshot has expired."""
    times = {s.snapshot_id: s.timestamp_ms / 1000 for s in tbl.metadata.snapshots}
    entries = tbl.inspect.entries().select(["status", "snapshot_id", "sequence_number", "data_file"]).to_pylist()
    return {e["data_file"]["file_path"]: (e["sequence_number"] or 0, times.get(e["snapshot_id"]))
            for e in entries if e["status"] != 2}                 # 2 = deleted


def of_table(tbl, facts: TableFacts, actions: list[Action], small: int) -> list[MergeableFile]:
    """The small files of a PyIceberg table that the plan combines with others, oldest first."""
    schema, current = tbl.schema(), tbl.spec().spec_id
    fields: dict[str, tuple[str, str]] = {}
    for spec in sorted(tbl.specs().values(), key=lambda spec: spec.spec_id != current):     # older files may have another one
        for f in spec.fields:
            fields.setdefault(f.name, (schema.find_column_name(f.source_id), str(f.transform)))
    files = find(facts, actions, small, fields)
    if files and not any(_date_of(f, fields) is not None for f in facts.data_files):
        files = find(facts, actions, small, fields, _added(tbl))
    return files
