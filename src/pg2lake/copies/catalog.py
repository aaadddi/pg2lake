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


def is_s3(location) -> bool:
    """Whether a location is in S3 rather than on this computer."""
    return str(location).lower().startswith("s3://")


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


# Databases of earlier versions can also have records of formats that were dropped since (dropped.py). Nothing else may see those.
KNOWN = "format = 'parquet'"


@dataclass
class Conversion:
    """One row of the conversions table: one table written to one format, and what it cost.

    location is the folder holding the files. options records the layout
    choices (target_file_size, sort_by, partition_by, transform) so a later step, such as
    registering as Iceberg, can reuse the same partitioning. id is set by record().
    """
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
    """Path of the catalog database, creating the warehouse folder if needed."""
    warehouse.mkdir(parents=True, exist_ok=True)
    return warehouse / "pg2lake.db"


def _connect(warehouse: Path) -> sqlite3.Connection:
    """Open the catalog with dict-like rows, creating the conversions table on first use."""
    con = sqlite3.connect(_db_path(warehouse))
    con.row_factory = sqlite3.Row
    con.executescript(SCHEMA)
    return con


def claim(warehouse: Path, source: str, connection_id: str) -> bool:
    """Tie this warehouse to one source, on its first conversion. True if it was free.

    Copies are named after tables only, so converting a second database into the same folder would silently replace the
    first one's copies. `connection_id` (connections.connection_id) says which source it is, its kind included; `source`
    (config.source_id) is its address, for the message. A note from before the id was saved gets it here if the address is
    the same, and a warehouse from before there were notes is claimed as it is.
    """
    with _connect(warehouse) as con:
        con.execute("BEGIN IMMEDIATE")                # one process at a time: another may be adding the column
        con.execute("CREATE TABLE IF NOT EXISTS source (id INTEGER PRIMARY KEY CHECK (id = 1), name TEXT NOT NULL, "
                    "connection_id TEXT)")
        if "connection_id" not in {c["name"] for c in con.execute("PRAGMA table_info(source)")}:
            con.execute("ALTER TABLE source ADD COLUMN connection_id TEXT")
        new = con.execute("INSERT OR IGNORE INTO source (id, name, connection_id) VALUES (1, ?, ?)",
                          (source, connection_id)).rowcount == 1
        con.execute("UPDATE source SET connection_id = ? WHERE connection_id IS NULL AND name = ?", (connection_id, source))
        name, owner = con.execute("SELECT name, connection_id FROM source").fetchone()
    if owner != connection_id:
        what = f"copies of {name}, not {source}" if name != source else f"copies of another kind of database at {source}"
        raise ValueError(f"{warehouse.parent} already holds {what}. "
                         "Use another --home, or leave it out to give each database its own folder.")
    return new


def release(warehouse: Path) -> None:
    """Undo a claim whose first conversion failed, so the folder can be used for another database. Kept if anything
    was converted in the meantime."""
    with _connect(warehouse) as con:
        con.execute("DELETE FROM source WHERE NOT EXISTS (SELECT 1 FROM conversions)")


def record(warehouse: Path, c: Conversion) -> Conversion:
    """Insert a conversion, set its id, and return it. JSON-encodes options and file_sizes."""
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
    """Turn a conversions row back into a Conversion (decoding the JSON columns)."""
    d = dict(r)
    d["options"] = json.loads(d["options"])
    d["file_sizes"] = json.loads(d["file_sizes"])
    return Conversion(**d)


def latest(warehouse: Path, table: str | None = None, fmt: str | None = None) -> list[Conversion]:
    """Latest conversion per (table, format), whether or not its files can be found."""
    if not (warehouse / "pg2lake.db").exists():       # nothing converted: don't create the catalog just to look
        return []
    sql = f"""
        SELECT * FROM conversions c
        WHERE {KNOWN} AND id = (SELECT MAX(id) FROM conversions WHERE source_table = c.source_table AND format = c.format)
    """
    args: list = []
    if table:
        sql += " AND source_table = ?"
        args.append(table)
    if fmt:
        sql += " AND format = ?"
        args.append(fmt)
    with _connect(warehouse) as con:
        return [_row(r) for r in con.execute(sql + " ORDER BY source_table, format", args)]


def current(warehouse: Path, table: str | None = None, fmt: str | None = None) -> list[Conversion]:
    """Latest conversion per (table, format) whose files still exist. A copy in S3 always counts: asking S3 each time
    would be slow, and the engines check its files when they open it."""
    return [c for c in latest(warehouse, table, fmt) if is_s3(c.location) or Path(c.location).exists()]


def history(warehouse: Path, table: str | None = None) -> list[Conversion]:
    """Every conversion, oldest first, optionally for one table, including superseded ones."""
    sql, args = f"SELECT * FROM conversions WHERE {KNOWN}", []
    if table:
        sql, args = sql + " AND source_table = ?", [table]
    with _connect(warehouse) as con:
        return [_row(r) for r in con.execute(sql + " ORDER BY id", args)]


def dropped(warehouse: Path, formats: list[str]) -> list[Conversion]:
    """The records of copies in formats pg2lake no longer has, oldest first."""
    if not (warehouse / "pg2lake.db").exists():
        return []
    with _connect(warehouse) as con:
        return [_row(r) for r in con.execute(
            f"SELECT * FROM conversions WHERE format IN ({', '.join('?' * len(formats))}) ORDER BY id", formats)]


def forget(warehouse: Path, fmt: str, location: str) -> None:
    """Remove the records of one copy."""
    with _connect(warehouse) as con:
        con.execute("DELETE FROM conversions WHERE format = ? AND location = ?", (fmt, location))


# ---------------------------------------------------------------- registrations

REG_SCHEMA = """
CREATE TABLE IF NOT EXISTS registrations (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    source_table     TEXT NOT NULL,
    table_format     TEXT NOT NULL,   -- iceberg, delta
    conversion_id    INTEGER,         -- the Parquet conversion whose files it points at
    location         TEXT NOT NULL,   -- Iceberg metadata.json / Delta table root
    data_files       INTEGER NOT NULL,
    metadata_files   INTEGER NOT NULL,
    metadata_bytes   INTEGER NOT NULL,
    register_seconds REAL NOT NULL,
    created_at       REAL NOT NULL
);
"""


@dataclass
class Registration:
    """One registration of a Parquet conversion as a table format (Iceberg or Delta).

    conversion_id is the Parquet conversion whose files the table points at: if a newer
    conversion exists, the registration is stale (see tableformats.status).
    """
    source_table: str
    table_format: str
    conversion_id: int | None
    location: str
    data_files: int
    metadata_files: int
    metadata_bytes: int
    register_seconds: float
    created_at: float = field(default_factory=time.time)
    id: int | None = None
    kept: bool = False          # not saved: nothing was registered, because the repaired table there is up to date


def record_registration(warehouse: Path, r: Registration) -> Registration:
    """Insert a registration, set its id, and return it."""
    d = asdict(r)
    d.pop("id")
    d.pop("kept")
    with _connect(warehouse) as con:
        con.executescript(REG_SCHEMA)
        r.id = con.execute(
            f"INSERT INTO registrations ({', '.join(d)}) VALUES ({', '.join('?' * len(d))})", list(d.values())
        ).lastrowid
    return r


def latest_registration(warehouse: Path, table: str, table_format: str) -> Registration | None:
    """The most recent registration of `table` as `table_format`, or None."""
    with _connect(warehouse) as con:
        con.executescript(REG_SCHEMA)
        row = con.execute(
            "SELECT * FROM registrations WHERE source_table = ? AND table_format = ? ORDER BY id DESC LIMIT 1",
            (table, table_format),
        ).fetchone()
    return Registration(**dict(row)) if row else None
