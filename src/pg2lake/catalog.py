"""The pg2lake catalog: every converted dataset, its layout options and what writing it cost.

A SQLite file next to the Iceberg catalog (warehouse/pg2lake.db). Each conversion is kept
as a row, so history survives re-conversions; the current dataset for a (table, format)
pair is its latest row.
"""

import json
import sqlite3
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS conversions (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    source_table    TEXT NOT NULL,
    format          TEXT NOT NULL,
    location        TEXT NOT NULL,
    options         TEXT NOT NULL,   -- JSON: target_file_size, sort_by, partition_by, transform
    created_at      REAL NOT NULL,   -- unix seconds
    rows            INTEGER NOT NULL,
    data_files      INTEGER NOT NULL,
    data_bytes      INTEGER NOT NULL,
    file_sizes      TEXT NOT NULL,   -- JSON list of data file sizes
    metadata_files  INTEGER NOT NULL,
    metadata_bytes  INTEGER NOT NULL,
    write_seconds   REAL NOT NULL,
    pg_total_bytes  INTEGER          -- size of the Postgres source (table + indexes + TOAST)
);
"""


@dataclass
class Conversion:
    source_table: str
    format: str
    location: str
    options: dict
    rows: int
    data_files: int
    data_bytes: int
    file_sizes: list[int]
    metadata_files: int
    metadata_bytes: int
    write_seconds: float
    pg_total_bytes: int | None = None
    created_at: float = field(default_factory=time.time)
    id: int | None = None


def _db_path(warehouse: Path) -> Path:
    warehouse.mkdir(parents=True, exist_ok=True)
    return warehouse / "pg2lake.db"


def _connect(warehouse: Path) -> sqlite3.Connection:
    con = sqlite3.connect(_db_path(warehouse))
    con.row_factory = sqlite3.Row
    con.executescript(SCHEMA)
    return con


def record(warehouse: Path, c: Conversion) -> Conversion:
    d = asdict(c)
    d.pop("id")
    d["options"] = json.dumps(d["options"], sort_keys=True)
    d["file_sizes"] = json.dumps(d["file_sizes"])
    with _connect(warehouse) as con:
        cur = con.execute(
            f"INSERT INTO conversions ({', '.join(d)}) VALUES ({', '.join('?' * len(d))})", list(d.values())
        )
        c.id = cur.lastrowid
    return c


def _row(r: sqlite3.Row) -> Conversion:
    d = dict(r)
    d["options"] = json.loads(d["options"])
    d["file_sizes"] = json.loads(d["file_sizes"])
    return Conversion(**d)


def current(warehouse: Path, table: str | None = None, fmt: str | None = None) -> list[Conversion]:
    """Latest conversion per (table, format) whose files still exist."""
    sql = """
        SELECT * FROM conversions c
        WHERE id = (SELECT MAX(id) FROM conversions WHERE source_table = c.source_table AND format = c.format)
    """
    args: list = []
    if table:
        sql += " AND source_table = ?"
        args.append(table)
    if fmt:
        sql += " AND format = ?"
        args.append(fmt)
    with _connect(warehouse) as con:
        rows = [_row(r) for r in con.execute(sql + " ORDER BY source_table, format", args)]
    return [c for c in rows if Path(c.location).exists()]


def history(warehouse: Path, table: str | None = None) -> list[Conversion]:
    sql, args = "SELECT * FROM conversions", []
    if table:
        sql, args = sql + " WHERE source_table = ?", [table]
    with _connect(warehouse) as con:
        return [_row(r) for r in con.execute(sql + " ORDER BY id", args)]
