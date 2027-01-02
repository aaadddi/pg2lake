"""File formats: how to write a query result into each one, and how DuckDB reads it back.

Every writer streams Arrow record batches from a DuckDB query, so a table never has to
fit in memory, and rolls over to a new file near `target_bytes`. Files roll only between
batches (131k rows) or Parquet row groups (~123k rows), so a file is never smaller than that:

  parquet   DuckDB COPY (FILE_SIZE_BYTES, optional hive-style PARTITION_BY)
  orc       pyarrow.orc.ORCWriter (stripe size capped at the target, so files can roll)
  avro      fastavro, deflate codec (Avro schema derived from the Arrow schema)
  vortex    DuckDB COPY ... (FORMAT vortex) per chunk; rows per file estimated from the first file
  lance     lance.write_dataset with max_bytes_per_file (a Lance dataset: data/ + _versions/ + _transactions/)
  arrow     Arrow IPC file format (= Feather v2), zstd

Reading in DuckDB: parquet, avro, vortex and lance have DuckDB readers. ORC and Arrow IPC do
not, so they are scanned through pyarrow.dataset (`read_via` says so; timings include pyarrow).
"""

import os
import re
import shutil
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

import duckdb
import pyarrow as pa

from ..connection.duck import load_extension

# Rows per Arrow batch streamed from DuckDB. Writers check the file size between batches, so
# this is also the smallest step a file can grow by.
BATCH_ROWS = 131_072


@dataclass(frozen=True)
class Format:
    """A file format pg2lake can write, and how DuckDB reads it back.

    name is the id used everywhere (CLI, catalog, folder name); label is for display; layout
    is "columnar" or "row-based"; extension is the data file suffix.
    """
    name: str
    label: str
    layout: str
    extension: str
    read_via: str                   # "duckdb" (native reader) or "pyarrow" (pyarrow.dataset scan)
    duckdb_extension: str | None    # DuckDB extension needed to read (and for vortex, write)
    supports_partitioning: bool = False


FORMATS: dict[str, Format] = {f.name: f for f in [
    Format("parquet", "Parquet", "columnar", ".parquet", "duckdb", None, supports_partitioning=True),
    Format("orc", "ORC", "columnar", ".orc", "pyarrow", None),
    Format("avro", "Avro", "row-based", ".avro", "duckdb", "avro"),
    Format("vortex", "Vortex", "columnar", ".vortex", "duckdb", "vortex"),
    Format("lance", "Lance", "columnar", ".lance", "duckdb", "lance"),
    Format("arrow", "Arrow IPC / Feather", "columnar, in-memory", ".arrow", "pyarrow", None),
]}


# Types that come back from DuckDB different from how they went in. The values are identical
# (tests check this); these are limits of the format or of DuckDB's reader for it.
TYPE_CHANGES: dict[str, dict[str, str]] = {
    "orc": {  # ORC timestamps are nanosecond precision
        "TIMESTAMP": "TIMESTAMP_NS",
        "TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ_NS",
    },
    "avro": {
        "SMALLINT": "INTEGER",                       # Avro has no 16-bit int
        "TIMESTAMP WITH TIME ZONE": "TIMESTAMP",     # read back as naive UTC: the zone is lost
    },
}


def get_format(name: str) -> Format:
    """The Format called `name`, or a ValueError listing the valid names."""
    try:
        return FORMATS[name]
    except KeyError:
        raise ValueError(f"Unknown format {name!r}; choose from {', '.join(FORMATS)}") from None


def location(out_dir: Path, fmt: str, table: str) -> Path:
    """Where a converted table lives: out/<format>/<table>. A Lance dataset is a folder named
    <table>.lance, which is also how DuckDB's lance extension recognises it."""
    return out_dir / fmt / (f"{table}.lance" if fmt == "lance" else table)


def writable() -> list[str]:
    """Formats this install can write: all of them, except Lance without the `lance` extra."""
    from importlib.util import find_spec

    return [n for n in FORMATS if n != "lance" or find_spec("lance")]


def parse_formats(text: str) -> list[str]:
    """"orc,avro" or "all" (every format this install can write) -> format names; rejects unknown names."""
    names = writable() if text.strip() == "all" else [n.strip() for n in text.split(",") if n.strip()]
    for n in names:
        get_format(n)
    return names


# ---------------------------------------------------------------- writing

@contextmanager
def storable(table: str, label: str):
    """Say which table has a date that can't be stored, instead of only "date value out of range". Avro can't hold infinite dates and
    those outside the years 1 to 9999, and DuckDB no timestamps after the year 294247."""
    try:
        yield
    except (OverflowError, duckdb.ConversionException) as e:
        raise ValueError(f"{table} holds a value {label} can't store, such as a date that is out of "
                         f"its range ({str(e).splitlines()[0]})") from None


def write(
    con: duckdb.DuckDBPyConnection,
    query: str,
    fmt: str,
    dest: Path,
    target_bytes: int,
    partition_col: str | None = None,
) -> int:
    """Write the result of `query` (run on `con`) into `dest` in format `fmt`. Returns rows written.

    `dest` is replaced only once the new copy is complete: files go to a temporary folder next
    to it first, so a failed or interrupted write leaves the previous copy in place.
    `partition_col` names a column of the query whose value becomes a hive-style folder
    (Parquet only); that column is not written into the files.
    """
    f = get_format(fmt)
    if fmt not in writable():
        raise ImportError('Writing Lance needs the lance extra: pip install "pg2lake[lance]"')
    if partition_col and not f.supports_partitioning:
        raise ValueError(f"Partitioning is only supported for parquet, not {fmt}")
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(f".{dest.name}.writing-{os.getpid()}")
    if tmp.exists():
        shutil.rmtree(tmp)
    try:
        rows = WRITERS[fmt](con, query, tmp, target_bytes, partition_col)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    # Swap in the finished copy. There is a brief moment with no copy at all, but never a
    # half-written one.
    if dest.exists():
        shutil.rmtree(dest)
    tmp.rename(dest)
    return rows


def _batches(con, query: str) -> pa.RecordBatchReader:
    """Stream the query result as Arrow record batches of BATCH_ROWS rows (never the whole table)."""
    return con.sql(query).to_arrow_reader(BATCH_ROWS)


def _at_least_one(reader: pa.RecordBatchReader):
    """The reader's batches, or one empty batch if there are none: an empty table still gets one
    file, which carries its schema, so the copy can be queried."""
    n = 0
    for n, batch in enumerate(reader, 1):
        yield batch
    if n == 0:
        yield pa.RecordBatch.from_pylist([], schema=reader.schema)


def _write_parquet(con, query, dest, target_bytes, partition_col) -> int:
    """DuckDB COPY to Parquet: zstd, files rolled at the target size, optional hive partitioning.

    The row count is read back from the Parquet footers, so it reflects what is on disk.
    """
    options = ["FORMAT parquet", "COMPRESSION zstd", f"FILE_SIZE_BYTES {int(target_bytes)}"]
    if partition_col:
        options.append(f'PARTITION_BY ("{partition_col}")')
    con.execute(f"COPY ({query}) TO '{dest}' ({', '.join(options)})")
    files = sorted(str(p) for p in dest.rglob("*.parquet"))
    if not files:       # partitioned and empty: write one file without rows, which carries the columns
        import pyarrow.parquet as pq

        folder = dest / f"{partition_col}=__HIVE_DEFAULT_PARTITION__"
        folder.mkdir(parents=True)
        # Not with COPY: DuckDB may mark columns without rows as never NULL, and PyIceberg then can't register the file.
        columns = con.sql(f"SELECT * EXCLUDE ({quote(partition_col)}) FROM ({query})").to_arrow_reader(BATCH_ROWS).schema
        pq.write_table(columns.empty_table(), folder / "data_0.parquet", compression="zstd")
        return 0
    return int(con.execute("SELECT COALESCE(SUM(num_rows), 0) FROM parquet_file_metadata(?)", [files]).fetchall()[0][0])


class _Roller:
    """Numbered files in `dest`; a new one starts when the current one reaches the target size."""

    def __init__(self, dest: Path, ext: str):
        dest.mkdir(parents=True)
        self.dest, self.ext, self.n = dest, ext, 0

    def next_path(self) -> Path:
        """The next numbered file name: part-00000<ext>, part-00001<ext>, ..."""
        p = self.dest / f"part-{self.n:05d}{self.ext}"
        self.n += 1
        return p


def _write_orc(con, query, dest, target_bytes, _) -> int:
    """pyarrow ORCWriter, one record batch at a time.

    The file size only grows when a stripe is flushed, so the stripe size is capped at the
    target (and at 64 MB) to let files roll near the target size.
    """
    import pyarrow.orc as orc

    reader = _batches(con, query)
    roller, rows, writer, path = _Roller(dest, ".orc"), 0, None, None
    stripe = int(min(64 * 1024 * 1024, max(target_bytes, 1024 * 1024)))
    for batch in _at_least_one(reader):
        if writer is None:
            path = roller.next_path()
            writer = orc.ORCWriter(str(path), compression="zstd", stripe_size=stripe)
        writer.write(pa.Table.from_batches([batch]))
        rows += batch.num_rows
        if path.stat().st_size >= target_bytes:  # only grows as stripes are flushed
            writer.close()
            writer = None
    if writer is not None:
        writer.close()
    return rows


def _write_arrow(con, query, dest, target_bytes, _) -> int:
    """Arrow IPC file format (Feather v2), zstd-compressed record batches."""
    reader = _batches(con, query)
    opts = pa.ipc.IpcWriteOptions(compression="zstd")
    roller, rows, writer, sink = _Roller(dest, ".arrow"), 0, None, None
    for batch in _at_least_one(reader):
        if writer is None:
            sink = pa.OSFile(str(roller.next_path()), "wb")
            writer = pa.ipc.new_file(sink, reader.schema, options=opts)
        writer.write_batch(batch)
        rows += batch.num_rows
        if sink.tell() >= target_bytes:
            writer.close(); sink.close()
            writer = None
    if writer is not None:
        writer.close(); sink.close()
    return rows


# The attribute of an Avro field that holds the column's real name, when Avro doesn't allow it.
AVRO_NAME = "pg2lake_name"


def avro_safe_names(names: list[str]) -> list[str]:
    """The name of each column inside an Avro file, where only letters, digits and _ are allowed. Names that are
    allowed stay as they are; the others get _ for each bad character, and a number if that name is taken."""
    def allowed(name: str) -> bool:
        return re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) is not None

    taken = {n.lower() for n in names if allowed(n)}        # DuckDB ignores case in column names
    out = []
    for name in names:
        safe = name
        if not allowed(name):
            base = re.sub(r"[^A-Za-z0-9_]", "_", name)
            base = safe = f"_{base}" if not base or base[0].isdigit() else base
            n = 2
            while safe.lower() in taken:
                safe, n = f"{base}_{n}", n + 1
            taken.add(safe.lower())
        out.append(safe)
    return out


def avro_renames(dest: Path) -> list[tuple[str, str]]:
    """[(name in the files, real name)] for every column of an Avro copy, or [] if all are the same."""
    path = next(iter(sorted(dest.glob("*.avro"))), None)
    if path is None:
        return []
    with open(path, "rb") as f:
        return avro_names(f)


def avro_names(file) -> list[tuple[str, str]]:
    """avro_renames for one open Avro file."""
    import fastavro

    fields = fastavro.reader(file).writer_schema["fields"]
    if not any(AVRO_NAME in x for x in fields):
        return []
    return [(x["name"], x.get(AVRO_NAME, x["name"])) for x in fields]


def avro_schema(schema: pa.Schema, name: str = "row") -> dict:
    """Arrow schema -> Avro record schema. Every field is nullable (DuckDB doesn't carry NOT NULL).
    A column whose name Avro doesn't allow gets a safe one, with the real name next to it (AVRO_NAME)."""

    def avro_type(t: pa.DataType):
        """Avro type for one Arrow type, as a nullable union ["null", type]."""
        if pa.types.is_boolean(t):
            return "boolean"
        if pa.types.is_int8(t) or pa.types.is_int16(t) or pa.types.is_int32(t):
            return "int"
        if pa.types.is_int64(t):
            return "long"
        if pa.types.is_float32(t):
            return "float"
        if pa.types.is_float64(t):
            return "double"
        if pa.types.is_decimal(t):
            return {"type": "bytes", "logicalType": "decimal", "precision": t.precision, "scale": t.scale}
        if pa.types.is_date32(t):
            return {"type": "int", "logicalType": "date"}
        if pa.types.is_timestamp(t):
            # Avro has local-timestamp-micros for zone-less timestamps, but DuckDB's Avro reader
            # doesn't support it, so both kinds are written as timestamp-micros (see _avro_rows).
            return {"type": "long", "logicalType": "timestamp-micros"}
        if pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_string_view(t):
            return "string"
        if pa.types.is_binary(t) or pa.types.is_large_binary(t):
            return "bytes"
        raise ValueError(f"No Avro mapping for Arrow type {t} yet")

    fields = [{"name": safe, "type": ["null", avro_type(f.type)], "default": None}
              | ({AVRO_NAME: f.name} if safe != f.name else {})
              for f, safe in zip(schema, avro_safe_names(schema.names))]
    return {"type": "record", "name": name, "fields": fields}


def _avro_rows(batch: pa.RecordBatch) -> list[dict]:
    """Rows for fastavro, under the names used in the file. Timestamps are passed as their raw microseconds since the epoch,
    so no Python datetime (and no local-time-zone guess for naive values) is involved."""
    cols = []
    for f, col in zip(batch.schema, batch.columns):
        if pa.types.is_timestamp(f.type):
            col = col.cast(pa.timestamp("us", tz=f.type.tz)).cast(pa.int64())
        cols.append(col)
    return pa.RecordBatch.from_arrays(cols, names=avro_safe_names(batch.schema.names)).to_pylist()


def _write_avro(con, query, dest, target_bytes, _) -> int:
    """fastavro with the deflate codec (zstd would need another library).

    Avro is row-based: every value goes through a Python dict, so this is by far the slowest writer.
    """
    import fastavro

    reader = _batches(con, query)
    parsed = fastavro.parse_schema(avro_schema(reader.schema))
    roller, rows, fh, writer = _Roller(dest, ".avro"), 0, None, None
    for batch in _at_least_one(reader):
        if writer is None:
            fh = open(roller.next_path(), "wb")
            writer = fastavro.write.Writer(fh, parsed, codec="deflate")
        for rec in _avro_rows(batch):
            writer.write(rec)
        writer.flush()
        rows += batch.num_rows
        if fh.tell() >= target_bytes:
            writer.flush(); fh.close()
            writer = None
    if writer is not None:
        writer.flush(); fh.close()
    return rows


def _write_vortex(con, query, dest, target_bytes, _) -> int:
    """DuckDB COPY ... (FORMAT vortex), one COPY per file.

    DuckDB's vortex writer has no FILE_SIZE_BYTES, so batches are buffered and written as
    separate files. Rows per file come from a probe: the first 2 batches are written to a
    scratch file to measure bytes per row, then deleted.
    """
    out = duckdb.connect()  # separate connection: `con` is busy streaming the query
    load_extension(out, "vortex")
    reader = _batches(con, query)
    # A new name each time: the reader remembers a file by its path for as long as the process runs, so it would read a
    # replaced one with the old one's layout.
    roller = _Roller(dest, f"-{uuid.uuid4().hex[:8]}.vortex")
    rows, rows_per_file, pending, pending_rows = 0, None, [], 0

    def copy(batches, path):
        """Write the buffered batches to one Vortex file through the second DuckDB connection."""
        out.register("__chunk", pa.Table.from_batches(batches, schema=reader.schema))
        out.execute(f"COPY __chunk TO '{path}' (FORMAT vortex)")
        out.unregister("__chunk")

    def estimate():
        """Measure bytes per row from a probe file, and size every later file from it."""
        nonlocal rows_per_file
        probe = dest / ".probe.vortex"
        copy(pending, probe)
        rows_per_file = max(10_000, int(pending_rows * target_bytes / max(probe.stat().st_size, 1)))
        probe.unlink()

    for batch in _at_least_one(reader):
        pending.append(batch)
        pending_rows += batch.num_rows
        rows += batch.num_rows
        if rows_per_file is None and pending_rows >= 2 * BATCH_ROWS:
            estimate()
        if rows_per_file is not None and pending_rows >= rows_per_file:
            copy(pending, roller.next_path())
            pending, pending_rows = [], 0
    if pending_rows or roller.n == 0:
        copy(pending, roller.next_path())
    out.close()
    return rows


def _write_lance(con, query, dest, target_bytes, _) -> int:
    """lance.write_dataset: creates a Lance dataset (data/ files + _versions/ + _transactions/)."""
    import lance

    reader = _batches(con, query)
    ds = lance.write_dataset(reader, str(dest), mode="create",
                             max_bytes_per_file=int(target_bytes), max_rows_per_file=2**32 - 1)
    return ds.count_rows()


WRITERS: dict[str, Callable] = {
    "parquet": _write_parquet,
    "orc": _write_orc,
    "avro": _write_avro,
    "vortex": _write_vortex,
    "lance": _write_lance,
    "arrow": _write_arrow,
}


# ---------------------------------------------------------------- measuring

def _files(root: Path) -> list[Path]:
    """Every file under `root`, sorted, skipping hidden ones (temporary or probe files)."""
    return sorted(p for p in root.rglob("*") if p.is_file() and not p.name.startswith("."))


def measure(fmt: str, dest: Path) -> dict:
    """Data files vs metadata files on disk, with sizes.

    For plain file formats everything is data (their footers/headers live inside the files).
    For Lance, data/ holds the data and the rest (_versions, _transactions, _indices) is metadata.
    """
    data, meta = [], []
    for p in _files(dest):
        rel = p.relative_to(dest).parts
        if fmt == "lance":
            (data if rel[0] == "data" else meta).append(p)
        elif rel[0] == "_delta_log":
            continue  # belongs to a Delta registration, measured there
        else:
            (data if p.suffix == get_format(fmt).extension else meta).append(p)
    sizes = [p.stat().st_size for p in data]
    return {
        "data_files": len(data),
        "data_bytes": sum(sizes),
        "file_sizes": sizes,
        "metadata_files": len(meta),
        "metadata_bytes": sum(p.stat().st_size for p in meta),
    }


def written(dest: Path) -> list[int]:
    """When each Parquet file of a copy was written, as the disk tells it. Saved with the copy, to notice files that were
    replaced without being recorded: their sizes can be the same by chance."""
    return [Path(p).stat().st_mtime_ns for p in parquet_files(dest)]


# ---------------------------------------------------------------- reading in DuckDB

def quote(name: str) -> str:
    """Quote an identifier for DuckDB (double quotes, embedded quotes doubled)."""
    return '"' + name.replace('"', '""') + '"'


def duckdb_source(con: duckdb.DuckDBPyConnection, fmt: str, dest: Path, alias: str) -> str:
    """A FROM-clause expression that reads the dataset at `dest` on `con`.

    For pyarrow-read formats this registers a pyarrow dataset named `alias` on `con`;
    such objects are visible on `con` only, not on its cursors.
    """
    f = get_format(fmt)
    if f.duckdb_extension:
        load_extension(con, f.duckdb_extension)
    files = f"'{dest}/**/*{f.extension}'"
    if fmt == "parquet":
        # Explicit list: a Delta registration adds _delta_log/ here, whose checkpoints are .parquet too.
        return f"read_parquet({parquet_files(dest)!r}, hive_partitioning = false)"
    if fmt == "avro":
        return avro_source(files, avro_renames(dest))
    if fmt == "vortex":
        return f"read_vortex({files})"
    if fmt == "lance":
        return f"'{dest}'"
    import pyarrow.dataset as pads

    con.register(alias, pads.dataset(str(dest), format="ipc" if fmt == "arrow" else "orc"))
    return quote(alias)


def avro_source(files: str, renames: list[tuple[str, str]]) -> str:
    """Read Avro files (a path, pattern or list, as SQL) in DuckDB, with the columns' real names."""
    if not renames:
        return f"read_avro({files})"
    return f"(SELECT {', '.join(f'{quote(a)} AS {quote(b)}' for a, b in renames)} FROM read_avro({files}))"


def parquet_files(dest: Path) -> list[str]:
    """Data files of a Parquet copy, leaving out Delta's _delta_log/ (its checkpoints are Parquet too)."""
    return sorted(str(p) for p in dest.rglob("*.parquet") if "_delta_log" not in p.relative_to(dest).parts)


def dir_size(path: Path) -> int:
    """Total bytes of the files under `path` (0 if it doesn't exist)."""
    return sum(os.path.getsize(p) for p in _files(path)) if path.exists() else 0
