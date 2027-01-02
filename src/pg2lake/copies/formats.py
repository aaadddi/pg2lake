"""The file format of the copies, Parquet: how to write a query result, and how DuckDB reads it back.

DuckDB's COPY streams the query, so a table never has to fit in memory, and starts a new file near `target_bytes`. Files roll
only between row groups (~123k rows), so a file is never smaller than that.
"""

import os
import shutil
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import duckdb


@dataclass(frozen=True)
class Format:
    """A file format pg2lake can write. name is the id used everywhere (CLI, catalog, folder name); label is for display;
    extension is the data file suffix."""
    name: str
    label: str
    extension: str


FORMATS: dict[str, Format] = {"parquet": Format("parquet", "Parquet", ".parquet")}
# What earlier versions could write too. dropped.py deletes the copies they made.
DROPPED = {"orc": "ORC", "avro": "Avro", "vortex": "Vortex", "lance": "Lance", "arrow": "Arrow IPC"}


def get_format(name: str) -> Format:
    """The Format called `name`, or a ValueError listing the valid names."""
    try:
        return FORMATS[name]
    except KeyError:
        if name in DROPPED:
            raise ValueError(f"pg2lake no longer makes {DROPPED[name]} copies, only Parquet") from None
        raise ValueError(f"Unknown format {name!r}; choose from {', '.join(FORMATS)}") from None


def location(out_dir: Path, fmt: str, table: str) -> Path:
    """Where a converted table lives: out/<format>/<table>."""
    return out_dir / fmt / table


def parse_formats(text: str) -> list[str]:
    """"parquet" or "all" -> format names; rejects unknown names."""
    names = list(FORMATS) if text.strip() == "all" else [n.strip() for n in text.split(",") if n.strip()]
    for n in names:
        get_format(n)
    return names


# ---------------------------------------------------------------- writing

@contextmanager
def storable(table: str, label: str):
    """Say which table has a date that can't be stored, instead of only "date value out of range". DuckDB has no timestamps
    after the year 294247."""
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
    `partition_col` names a column of the query whose value becomes a hive-style folder; that column is not written into the files.
    """
    get_format(fmt)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(f".{dest.name}.writing-{os.getpid()}")
    if tmp.exists():
        shutil.rmtree(tmp)
    try:
        rows = _write_parquet(con, query, tmp, target_bytes, partition_col)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    # Swap in the finished copy. There is a brief moment with no copy at all, but never a
    # half-written one.
    if dest.exists():
        shutil.rmtree(dest)
    tmp.rename(dest)
    return rows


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
        columns = con.sql(f"SELECT * EXCLUDE ({quote(partition_col)}) FROM ({query})").to_arrow_reader().schema
        pq.write_table(columns.empty_table(), folder / "data_0.parquet", compression="zstd")
        return 0
    return int(con.execute("SELECT COALESCE(SUM(num_rows), 0) FROM parquet_file_metadata(?)", [files]).fetchall()[0][0])


# ---------------------------------------------------------------- measuring

def _files(root: Path) -> list[Path]:
    """Every file under `root`, sorted, skipping hidden ones (temporary or probe files)."""
    return sorted(p for p in root.rglob("*") if p.is_file() and not p.name.startswith("."))


def measure(fmt: str, dest: Path) -> dict:
    """Data files vs other files on disk, with sizes. Parquet's own metadata is inside its data files."""
    data, meta = [], []
    for p in _files(dest):
        if p.relative_to(dest).parts[0] == "_delta_log":
            continue  # belongs to a Delta registration, measured there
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


def duckdb_source(dest: Path) -> str:
    """A FROM-clause expression that reads the copy at `dest`."""
    # Explicit list: a Delta registration adds _delta_log/ here, whose checkpoints are .parquet too.
    return f"read_parquet({parquet_files(dest)!r}, hive_partitioning = false)"


def parquet_files(dest: Path) -> list[str]:
    """Data files of a Parquet copy, leaving out Delta's _delta_log/ (its checkpoints are Parquet too)."""
    return sorted(str(p) for p in dest.rglob("*.parquet") if "_delta_log" not in p.relative_to(dest).parts)
