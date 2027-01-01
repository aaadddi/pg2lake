"""Dates that Python can't hold: infinite ones, and those before year 1 or after 9999.

Parquet stores them exactly. But PyIceberg and delta-rs also record each column's smallest and largest value per file, as real
dates, and fail on these. So the files that hold such a date get no smallest and largest value for that column. Queries that
filter on the column then read those files instead of skipping them; the results are the same.
"""

from collections import defaultdict

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyiceberg.table import TableProperties

METRICS = TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX      # + "." + column: what to record about it
WHAT = "a date that is infinite or outside the years 1 to 9999"


def _fits(read) -> bool:
    """Whether Python can hold the date that `read` gives."""
    try:
        read()
    except (OverflowError, ValueError):
        return False
    return True


def _is_date(column_type: pa.DataType) -> bool:
    """Whether a column holds dates or timestamps."""
    return pa.types.is_date(column_type) or pa.types.is_timestamp(column_type)


def in_rows(data: pa.Table) -> set[str]:
    """The columns of an Arrow table that hold such a date."""
    found = set()
    for field, column in zip(data.schema, data.columns):
        if _is_date(field.type):
            ends = pc.min_max(column)
            if not (_fits(ends["min"].as_py) and _fits(ends["max"].as_py)):
                found.add(field.name)
    return found


def in_file(metadata: pq.FileMetaData) -> set[str]:
    """The columns of a Parquet file that hold such a date, from its footer."""
    found, schema = set(), metadata.schema.to_arrow_schema()
    for group in range(metadata.num_row_groups):
        for at, field in enumerate(schema):
            column = metadata.row_group(group).column(at)
            if _is_date(field.type) and column.is_stats_set:
                ends = column.statistics
                if not (_fits(lambda: ends.min) and _fits(lambda: ends.max)):
                    found.add(field.name)
    return found


def without_ends(columns: set[str]) -> dict[str, str]:
    """The Iceberg table properties that leave out the smallest and largest value of these columns."""
    return {f"{METRICS}.{column}": "counts" for column in columns}


def for_writing(metadata, columns: set[str]):
    """An Iceberg table's metadata for describing new files with. The table itself isn't changed."""
    return metadata.model_copy(update={"properties": {**metadata.properties, **without_ends(columns)}}) if columns else metadata


def add_files(tbl, files: list[str]) -> None:
    """PyIceberg's add_files, also for Parquet files that hold such dates."""
    try:
        tbl.add_files(file_paths=files)
    except OverflowError:
        _add_described(tbl, files)


def _add_described(tbl, files: list[str]) -> None:
    """Add Parquet files in one commit, each described without the values that don't fit."""
    from pyiceberg.table import _parquet_files_to_data_files

    groups = defaultdict(list)
    for path in files:
        with tbl.io.new_input(path).open() as file:
            groups[frozenset(in_file(pq.read_metadata(file)))].append(path)
    partitioned_by = {tbl.schema().find_column_name(field.source_id) for field in tbl.spec().fields}
    if found := partitioned_by & set().union(*groups):
        raise ValueError(f"{tbl.name()[-1]} can't be an Iceberg table partitioned by {', '.join(sorted(found))}: that column holds {WHAT}. "
                         "Convert it again with another partition column, or without one.")
    with tbl.transaction() as tx:
        if tx.table_metadata.name_mapping() is None:       # files of other programs have no column ids: find columns by name
            tx.set_properties({TableProperties.DEFAULT_NAME_MAPPING: tbl.schema().name_mapping.model_dump_json()})
        with tx.update_snapshot().fast_append() as snapshot:
            for columns, paths in groups.items():
                for file in _parquet_files_to_data_files(for_writing(tx.table_metadata, columns), paths, tbl.io):
                    snapshot.append_data_file(file)


def delta_options(files: list[str]) -> dict[str, str] | None:
    """The Delta table options that leave out the smallest and largest value of columns with such dates. None if there are none.
    Delta has one list of columns for the whole table, not one per file."""
    metadata = [pq.read_metadata(path) for path in files]
    found = set().union(*(in_file(m) for m in metadata))
    if not found:
        return None
    names = [name for name in metadata[0].schema.to_arrow_schema().names if name not in found]
    if not names:                        # the list can't be empty
        return {"delta.dataSkippingNumIndexedCols": "0"}
    return {"delta.dataSkippingStatsColumns": ",".join("`" + name.replace("`", "``") + "`" for name in names)}


def first_rows(con, relation: str, limit: int) -> pa.Table:
    """The first rows of what goes in a FROM clause, to show: columns with such dates as text, because nothing could display them."""
    query = f"SELECT * FROM {relation} LIMIT {int(limit)}"
    data = con.sql(query).to_arrow_table()
    if not (found := in_rows(data)):
        return data
    names = ['"' + name.replace('"', '""') + '"' for name in data.column_names if name in found]
    as_text = ", ".join(f"CAST({name} AS VARCHAR) AS {name}" for name in names)
    return con.sql(f"SELECT * REPLACE ({as_text}) FROM ({query})").to_arrow_table()
