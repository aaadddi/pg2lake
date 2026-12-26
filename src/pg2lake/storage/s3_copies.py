"""Converted copies in S3: <folder>/<format>/<table>/, like on disk.

S3 can't rename, so a new copy can't be swapped in at once. It is written on this computer, uploaded to a
temporary place in the bucket, and then copied into position under names no earlier copy used. The caller records it
in the catalog and only then deletes the earlier files. If anything fails before that, the earlier copy is complete
and the new files are removed. Other programs that read the folder can see both copies for the few seconds in between;
pg2lake can't, because it only reads the files it recorded.
"""

import uuid
from pathlib import Path

from ..copies import formats
from ..copies.catalog import Conversion
from . import s3
from .folders import UNSAFE_CHARACTERS

UNREADABLE = {"vortex": "DuckDB's Vortex reader can't log in to S3, so the copy couldn't be checked or queried"}
ONLY_DUCKDB = "copies in S3 can only be read with DuckDB for now"


def location(folder: str, fmt: str, table: str) -> str:
    """Where a table's copy goes."""
    return f"{folder}/{formats.location(Path(), fmt, table)}"


def check(folder: str, fmt: str, table: str) -> None:
    """Refuse what can't work, before anything is read."""
    if fmt in UNREADABLE:
        raise ValueError(f"{formats.get_format(fmt).label} copies can't be kept in S3: {UNREADABLE[fmt]}")
    if bad := sorted(set(table) & set(UNSAFE_CHARACTERS)):
        raise ValueError(f"Can't copy {table!r} to S3: its name becomes a folder there, which can't contain {' '.join(bad)}")
    s3.check_writable(folder)


def publish(local: Path, folder: str, fmt: str, table: str) -> tuple[dict[str, int], list[str]]:
    """Put a finished local copy in position. Returns its files as {name: bytes}, data and metadata, and the names of
    the files that were there before and aren't part of it: delete those once the new copy is recorded."""
    place, run = location(folder, fmt, table), uuid.uuid4().hex[:12]
    sizes = {p.relative_to(local).as_posix(): p.stat().st_size for p in sorted(local.rglob("*")) if p.is_file()}
    # A Lance dataset refers to its files by name. Those have unique names already, except the version file, which
    # makes the new files the current ones: it goes last.
    names = {n: n if fmt == "lance" else (Path(n).parent / f"{run}-{Path(n).name}").as_posix() for n in sizes}
    last = {n: names.pop(n) for n in list(names) if fmt == "lance" and n.startswith("_versions/")}
    before, staging = set(s3.files(place)), f"{folder}/.pg2lake-upload-{run}"
    try:
        s3.upload(local, list(sizes), staging)
        s3.copy(staging, place, names)
        s3.copy(staging, place, last)
    except BaseException:
        s3.delete(place, (set(names.values()) & set(s3.files(place))) - before)
        raise
    finally:
        s3.delete_folder(staging)
    files = {(names | last)[n]: size for n, size in sizes.items()}
    return files, sorted(before - set(files))


def data_files(c: Conversion) -> list[tuple[str, int]]:
    """(address, bytes) of a copy's data files, as recorded."""
    ext = formats.get_format(c.format).extension
    return [(f"{c.location}/{n}", size) for n, size in c.options["files"].items() if n.endswith(ext)]


def duckdb_source(con, c: Conversion, alias: str) -> str:
    """A FROM-clause expression that reads the copy, like formats.duckdb_source. An error if its files changed."""
    there = s3.files(c.location)
    if gone := [n for n, size in c.options["files"].items() if there.get(n) != size]:
        raise ValueError(f"{len(gone)} of {len(c.options['files'])} files in {c.location} are gone or were changed; "
                         "convert again")
    paths = [path for path, _ in data_files(c)]
    if c.format == "lance":
        import lance

        con.register(alias, lance.dataset(c.location, storage_options=s3.lance_options(c.location)))
        return formats.quote(alias)
    if c.format in ("orc", "arrow"):
        import pyarrow.dataset as pads

        con.register(alias, pads.dataset([p.removeprefix(s3.PREFIX) for p in paths], filesystem=s3.filesystem(c.location),
                                         format="ipc" if c.format == "arrow" else "orc"))
        return formats.quote(alias)
    s3.attach(con, c.location)
    if c.format == "parquet":
        return f"read_parquet({paths!r}, hive_partitioning = false)"
    formats.load_extension(con, "avro")
    with s3.filesystem(c.location).open_input_file(paths[0].removeprefix(s3.PREFIX)) as f:
        return formats.avro_source(repr(paths), formats.avro_names(f))
