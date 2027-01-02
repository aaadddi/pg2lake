"""Which small files a repair would combine with others, by name. From metadata only, like the health score.

  of_table(tbl, ...)  -> Mergeable    reads what find() needs besides the facts
  find(facts, ...)    -> Mergeable    pure: follows the plan that repair.plan() made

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
UNKNOWN = object()              # the metadata doesn't say which new partition a file's rows go to

Fields = dict[str, tuple[str, str]]         # the partition fields of one spec: name -> (column, transform)


@dataclass
class MergeableFile:
    """One small file, and what the plan combines it with."""

    path: str
    partition: str              # such as "2023-02"; "" in a table without partitions
    size: int
    records: int
    merged_with: str
    added: float | None = None  # when it was added; only read if the partitions have no dates to sort by


@dataclass
class Mergeable:
    """The files to list, and how many small ones can't be judged: they have an older partitioning that doesn't say
    which new partition their rows go to. The repair rewrites those too."""

    files: list[MergeableFile]
    unknown: int = 0


def _as_date(value, transform: str):
    """A partition value as a numpy date in the transform's unit, or None if it isn't a date."""
    if isinstance(value, dt.datetime):                           # identity of a timestamp: every microsecond counts
        value = value.astimezone(dt.UTC).replace(tzinfo=None) if value.tzinfo else value
        return np.datetime64(value, "us")
    if isinstance(value, dt.date):                               # day, or identity of a date
        return np.datetime64(value, "D")
    return np.datetime64(value, DATE_UNITS[transform]) if value is not None and transform in DATE_UNITS else None


def _label(value) -> str:
    """A partition value or numpy date as people write it: 2023, 2023-02, 2023-02-05, 2023-02-05 07:00."""
    if value is None:
        return "no value"
    if not isinstance(value, np.datetime64):
        return str(value)
    text = str(value).replace("T", " ").removesuffix(".000000")
    return text + (":00" if np.datetime_data(value)[0] == "h" else "")


def _comparable(value, transform: str):
    """A partition value that is equal only for the same partition: a numpy date, or else the value itself."""
    date = _as_date(value, transform)
    return value if date is None else date


def _value_after(file: DataFile, fields: Fields, column: str, transform: str):
    """The value that a file's rows get for one partition field of the rewritten table. None is a real "no value".

    `fields` is the file's own partitioning. It can be finer, such as month when the new one is year. If it is coarser, or
    about other columns, the answer is UNKNOWN.
    """
    values = dict(file.partition)
    for name, (of_column, had) in fields.items():
        if of_column != column:
            continue
        value = _comparable(values.get(name), had)
        if had == transform:
            return value
        if transform in DATE_UNITS:
            finer = had in DATE_UNITS and ORDER.index(had) > ORDER.index(transform)
            if finer or had == "identity" and (value is None or isinstance(value, np.datetime64)):
                return value if value is None else value.astype(f"datetime64[{DATE_UNITS[transform]}]")
    return UNKNOWN


def _date_of(file: DataFile, fields: Fields):
    """The first date in a file's partition, to sort by. None if there is none."""
    values = dict(file.partition)
    dates = (_as_date(values.get(name), transform) for name, (_, transform) in fields.items())
    return next((d for d in dates if d is not None), None)


def _partition_label(file: DataFile, fields: Fields) -> str:
    """A file's own partition, or "" without partitions."""
    values = dict(file.partition)
    return ", ".join(_label(_comparable(values.get(name), transform)) for name, (_, transform) in fields.items())


def find(facts: TableFacts, actions: list[Action], small: int, specs: dict[int, Fields],
         added: dict[str, tuple[int, float | None]] | None = None) -> Mergeable:
    """The small files that the plan combines with others, oldest first.

    `specs` has every partitioning that the table has had: its id -> its fields. `added` has, per path, the number of the
    commit that added the file and its time. It decides the order where partitions have no dates.
    """
    rewrite = next((a for a in actions if a.kind == "rewrite"), None)
    if rewrite is None:
        return Mergeable([])
    new = rewrite.params.get("partition")
    after = facts.partition_fields if new is None else [(new["column"], new["to"])] if new["to"] else []

    groups: dict[tuple, list[DataFile]] = defaultdict(list)       # what ends up in one partition of the rewritten table
    unknown = 0
    for f in facts.data_files:
        key = tuple(_value_after(f, specs.get(f.spec_id, {}), column, transform) for column, transform in after)
        if UNKNOWN in key:
            unknown += f.size < small
        else:
            groups[key].append(f)

    result = []
    for key, files in groups.items():
        needed = max(1, math.ceil(sum(f.size for f in files) / rewrite.params["target_file_size"]))
        if len(files) <= needed:
            continue
        others = f"the other files of {', '.join(map(_label, key))}" if after else "all other files"
        result += [(f, others) for f in files if f.size < small]

    added = added or {}

    def by_date(item) -> tuple:
        """Oldest date first, files without one last, then the order in which they were added."""
        date = _date_of(item[0], specs.get(item[0].spec_id, {}))
        when = (1, 0) if date is None else (0, int(date.astype("datetime64[us]").astype(int)))
        return *when, added.get(item[0].path, (0, None))[0], item[0].path

    return Mergeable([MergeableFile(f.path, _partition_label(f, specs.get(f.spec_id, {})), f.size, f.records, others,
                                    added.get(f.path, (0, None))[1]) for f, others in sorted(result, key=by_date)], unknown)


def _added(tbl) -> dict[str, tuple[int, float | None]]:
    """Path -> (number of the commit that added the file, its time). The time is None once that snapshot has expired."""
    times = {s.snapshot_id: s.timestamp_ms / 1000 for s in tbl.metadata.snapshots}
    entries = tbl.inspect.entries().select(["status", "snapshot_id", "sequence_number", "data_file"]).to_pylist()
    return {e["data_file"]["file_path"]: (e["sequence_number"] or 0, times.get(e["snapshot_id"]))
            for e in entries if e["status"] != 2}                 # 2 = deleted


def of_table(tbl, facts: TableFacts, actions: list[Action], small: int) -> Mergeable:
    """The small files of a PyIceberg table that the plan combines with others, oldest first."""
    schema = tbl.schema()
    specs = {spec.spec_id: {f.name: (schema.find_column_name(f.source_id), str(f.transform)) for f in spec.fields
                            if str(f.transform) != "void"}                                  # void: a field that was removed
             for spec in tbl.specs().values()}
    found = find(facts, actions, small, specs)
    if found.files and not any(_date_of(f, specs.get(f.spec_id, {})) is not None for f in facts.data_files):
        found = find(facts, actions, small, specs, _added(tbl))
    return found
