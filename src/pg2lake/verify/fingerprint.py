"""The fingerprint of a table's rows: a 64-bit hash of every whole row, added up.

`verify` compares the source's with a copy's. And `convert` saves the one of the rows it writes, taken inside the query
that writes them: the source is read once, and the fingerprint is of exactly those rows even if the table is changing.
When a copy later differs from the source, it tells which of the two changed.
"""

import threading
from dataclasses import asdict, dataclass

import duckdb

from ..connection import workspaces
from ..connection.config import Settings
from ..copies import catalog


def row_hash(columns: list[str]) -> str:
    """SQL for one row's 64-bit hash. The outer hash mixes the combined value once more, so that
    adding up many rows' hashes can't cancel out differences in a single column."""
    return f"hash(hash({', '.join(columns)}))"


def digest(columns: list[str]) -> str:
    """SQL aggregate: the order-independent fingerprint of all rows."""
    return f"SUM({row_hash(columns)}::HUGEINT)"


@dataclass
class Fingerprint:
    """The rows a copy was made from.

    digest    what digest() gives for them; None without rows
    columns   [name, DuckDB type] of each column, because the same number of another type has another hash
    duckdb    the DuckDB version: another one can hash differently
    """
    rows: int
    digest: int | None
    columns: list[list[str]]
    duckdb: str = duckdb.__version__


class Tap:
    """Watches the rows that pass through a query, and adds up their hashes."""

    def __init__(self, con, relation: str):
        """`relation` is what goes in the FROM clause; use self.relation in its place, once."""
        self.columns = [[r[0], r[1]] for r in con.execute(f"DESCRIBE SELECT * FROM {relation}").fetchall()]
        self._rows = self._total = 0
        self._lock = threading.Lock()                # DuckDB calls _see from several threads
        con.create_function("pg2lake_see", self._see, ["UBIGINT"], "BOOLEAN", type="arrow", side_effects=True)
        names = ['"' + name.replace('"', '""') + '"' for name, _ in self.columns]
        # A condition that is always true: DuckDB must ask it for every row, exactly once.
        self.relation = f"(SELECT * FROM {relation} WHERE pg2lake_see({row_hash(names)}))"

    def _see(self, hashes):
        """Add a batch of hashes, in halves so that the sums fit in 64 bits."""
        import pyarrow as pa
        import pyarrow.compute as pc

        high = pc.sum(pc.shift_right(hashes, pa.scalar(32, pa.uint64()))).as_py() or 0
        low = pc.sum(pc.bit_wise_and(hashes, pa.scalar(0xFFFFFFFF, pa.uint64()))).as_py() or 0
        with self._lock:
            self._rows += len(hashes)
            self._total += (high << 32) + low
        return pa.repeat(pa.scalar(True), len(hashes))

    def result(self) -> dict:
        """The fingerprint of the rows seen, as it is saved in a conversion's options."""
        return asdict(Fingerprint(self._rows, self._total if self._rows else None, self.columns))


def of_copy(settings: Settings, table: str, target: str) -> tuple[Fingerprint | None, float]:
    """(the fingerprint of the rows a copy was made from, when it was made). None if it wasn't saved, or can't be compared
    with this DuckDB version; the time is 0 for a table that replication made."""
    made_from = _conversion(settings, table, target)
    if made_from is None:
        return None, 0
    saved = made_from.options.get("fingerprint")
    found = Fingerprint(**saved) if saved else None
    return found if found and found.duckdb == duckdb.__version__ else None, made_from.created_at


def _conversion(settings: Settings, table: str, target: str) -> catalog.Conversion | None:
    """The conversion a copy comes from: for Iceberg and Delta, the Parquet one whose files were registered."""
    if workspaces.is_iceberg(target) and target != "iceberg":
        return None                                  # only replication makes those
    if target not in ("iceberg", "delta"):
        return next(iter(catalog.latest(settings.warehouse, table, target)), None)
    if target == "iceberg" and _made_by_replication(settings, table):
        return None
    registered = catalog.latest_registration(settings.warehouse, table, target)
    return next((c for c in catalog.history(settings.warehouse, table) if registered and c.id == registered.conversion_id), None)


def _made_by_replication(settings: Settings, table: str) -> bool:
    """Whether the Iceberg table began as a replicated one, also if it isn't updated any more."""
    from ..copies.lakehouse import CDC_SOURCE, get_catalog

    return CDC_SOURCE in get_catalog(settings).load_table((settings.namespace, table)).properties
