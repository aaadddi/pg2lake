"""Past versions of a replicated table. Every capture that changes a table makes a new Iceberg version.

A version can be opened until the retention removes it. `keep` protects one with an Iceberg tag.
"""

import pyarrow as pa

from ..connection.config import Settings
from ..connection.duck import connect as connect_duckdb
from ..connection.duck import load_extension
from ..copies.lakehouse import get_catalog
from ..storage import iceberg_files


def _load(settings: Settings, table: str):
    """The table as PyIceberg sees it now."""
    return get_catalog(settings).load_table((settings.namespace, table))


def _tag(snapshot_id: int) -> str:
    """The Iceberg tag that protects a table's version for one of our snapshots."""
    return f"pg2lake-snapshot-{snapshot_id}"


def current(settings: Settings, table: str) -> tuple[int | None, int]:
    """(version id, number of rows) of the table now. (None, 0) if it never had any data."""
    version = _load(settings, table).current_snapshot()
    if version is None:
        return None, 0
    return version.snapshot_id, int(version.summary.additional_properties.get("total-records", 0))


def protected(table) -> set[int]:
    """Version ids that a tag or branch refers to, which must not be expired. Takes a PyIceberg table."""
    return {ref.snapshot_id for ref in table.metadata.refs.values()}


def keep(settings: Settings, table: str, version: int, snapshot_id: int) -> None:
    """Protect a version from the retention."""
    _load(settings, table).manage_snapshots().create_tag(version, _tag(snapshot_id)).commit()


def release(settings: Settings, table: str, snapshot_id: int) -> None:
    """Undo keep(). The version is removed when the retention next applies. Fine if it isn't there."""
    from pyiceberg.exceptions import NoSuchTableError

    try:
        found = _load(settings, table)
    except NoSuchTableError:
        return
    if _tag(snapshot_id) in found.metadata.refs:
        found.manage_snapshots().remove_tag(_tag(snapshot_id)).commit()


def available(settings: Settings, table: str) -> set[int]:
    """Version ids that can still be opened."""
    from pyiceberg.exceptions import NoSuchTableError

    try:
        return {version.snapshot_id for version in _load(settings, table).metadata.snapshots}
    except NoSuchTableError:
        return set()


def read(settings: Settings, table: str, version: int, limit: int = 100) -> pa.Table:
    """The first rows of a table as it was in one version."""
    location = _load(settings, table).metadata_location
    with connect_duckdb() as con:
        load_extension(con, "iceberg")
        metadata = iceberg_files.let_read(con, location).replace("'", "''")
        return con.sql(f"SELECT * FROM iceberg_scan('{metadata}', snapshot_from_id = {int(version)}) "
                       f"LIMIT {int(limit)}").to_arrow_table()
