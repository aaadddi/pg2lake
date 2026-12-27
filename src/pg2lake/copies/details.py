"""The copies of one table as things to look at, find on disk and take away (the interface's Tables page).

  list_copies(settings, table, duck)   every copy, usable or not, with where it is and what is wrong with it
  locations(settings, table)           {target: its folder}, from the records on this computer: S3 isn't asked
  preview(duck, copy)                  its first rows
  download(duck, copy)                 (file name, bytes) of a copy that works on another computer

`duck` is the open DuckDBEngine: a copy is ready if that engine has a view for it.
"""

import io
import re
import tempfile
import zipfile
from dataclasses import dataclass, field
from pathlib import Path

from ..connection import workspaces
from ..connection.config import Settings
from ..query.runner import target_label
from ..storage import iceberg_files, s3, s3_copies
from . import catalog, lakehouse
from .formats import FORMATS, parquet_files

MAX_DOWNLOAD = 1024**3        # the browser gets it from this process's memory


@dataclass
class Copy:
    """One copy of a table in one format."""
    table: str
    format: str                              # target key: "parquet", "iceberg", "iceberg@backup", ...
    path: Path | str                         # its folder; text if it is in S3
    files: list[tuple[Path | str, int]] = field(default_factory=list)      # data files, bytes
    ready: bool = True
    detail: str = ""                         # why it isn't ready
    fixable: bool = False                    # registering it again would fix it
    parts: tuple[str, ...] = ()              # in S3: every file below `path`, metadata included
    looked: bool = True                      # False: S3 wasn't asked, so `files` isn't known

    @property
    def label(self) -> str:
        """The name shown for its format."""
        return target_label(self.format)

    @property
    def bytes(self) -> int:
        """Size of its data files."""
        return sum(n for _, n in self.files)


def _sized(files) -> list[tuple[Path, int]]:
    """(path, bytes) of the files that exist, sorted by path."""
    return [(Path(f), Path(f).stat().st_size) for f in sorted(files) if Path(f).exists()]


def _data_files(fmt: str, root: Path) -> list[tuple[Path, int]]:
    """The data files of one format in a folder, without metadata."""
    if fmt == "parquet":
        return _sized(parquet_files(root))               # not _delta_log's checkpoints
    return _sized(p for p in root.rglob(f"*{FORMATS[fmt].extension}") if p.is_file())


def list_copies(settings: Settings, table: str, duck, look_in_s3: bool = True) -> list[Copy]:
    """Table formats first, then file formats in the usual order. Without `look_in_s3`, S3 isn't asked: the files of an
    Iceberg table there aren't known then (`looked`). Those of the other copies are in pg2lake's own catalog."""
    out = []
    current = catalog.current(settings.warehouse, table)
    conversions = {c.format: Path(c.location) for c in current if not catalog.is_s3(c.location)}
    in_s3 = {c.format: c for c in current if catalog.is_s3(c.location)}
    for workspace in workspaces.every(settings).values():
        out += _iceberg_copy(workspace, table, look_in_s3, "parquet" in conversions)
    if "parquet" in conversions and (conversions["parquet"] / "_delta_log").exists():
        out.append(Copy(table, "delta", conversions["parquet"], _data_files("parquet", conversions["parquet"]),
                        fixable=True))
    for f in FORMATS:
        if f in conversions:
            out.append(Copy(table, f, conversions[f], _data_files(f, conversions[f])))
        elif f in in_s3:
            out.append(Copy(table, f, in_s3[f].location, s3_copies.data_files(in_s3[f]), parts=tuple(in_s3[f].options["files"])))
    for c in out:
        c.ready = table in duck.targets.get(c.format, [])
        c.detail = "" if c.ready else duck.problems.get(f"{c.format}.{table}", "")
    return out


def locations(settings: Settings, table: str) -> dict[str, str]:
    """{target: the folder with its copy of the table}, "s3://..." for those in S3. Only reads pg2lake's own records."""
    settings = workspaces.project(settings)
    out = {target: iceberg_files.plain(place).rpartition("/metadata/")[0]
           for target, name, place in lakehouse.every_version(settings) if name == table}
    out |= {c.format: str(c.location) for c in catalog.current(settings.warehouse, table)}
    if "parquet" in out and not catalog.is_s3(out["parquet"]) and (Path(out["parquet"]) / "_delta_log").exists():
        out["delta"] = out["parquet"]
    return out


def destination(settings: Settings, table: str, location: str) -> str:
    """A copy's folder, short enough for a list: "This computer", or the folder in S3 that was chosen for it."""
    if not location:
        return "—"
    return location.removesuffix(f"/{settings.namespace}/{table}") if catalog.is_s3(location) else "This computer"


def _iceberg_copy(settings: Settings, table: str, look_in_s3: bool, has_parquet: bool) -> list[Copy]:
    """The Iceberg copy in one workspace, if there is one. `has_parquet`: there is a Parquet copy on this computer."""
    target, place = workspaces.target_of(settings), lakehouse.in_s3(settings).get(table)
    if place and not look_in_s3:
        return [Copy(table, target, place, looked=False)]
    if table in dict(lakehouse.versions(settings)):
        tbl = lakehouse.get_catalog(settings).load_table((settings.namespace, table))
        in_bucket = catalog.is_s3(tbl.location())
        path = tbl.location() if in_bucket else Path(iceberg_files.plain(tbl.metadata_location)).parent.parent
        try:
            data = {iceberg_files.plain(t.file.file_path): t.file.file_size_in_bytes for t in tbl.scan().plan_files()}
            files = sorted(data.items()) if in_bucket else _sized(data)
        except Exception:                                # its metadata is damaged; `detail` says so
            files = []
        # Registering makes a table from the Parquet copy, so it must never replace one CDC made.
        return [Copy(table, target, path, files, fixable=has_parquet and lakehouse.CDC_SOURCE not in tbl.properties)]
    return []


def _view(c: Copy) -> str:
    """Named in full: an unqualified name could fall back to another copy of the table."""
    return '"{}"."{}"'.format(c.format, c.table.replace('"', '""'))


def preview(duck, c: Copy, limit: int = 100):
    """The first rows, as an Arrow table."""
    with duck.lock:
        duck.open_copies([(c.format, c.table)])
        return duck.con.sql(f"SELECT * FROM {_view(c)} LIMIT {int(limit)}").to_arrow_table()


def download_name(c: Copy) -> str:
    """File name of what download() returns."""
    name = re.sub(r"[^\w.-]", "_", c.table)
    if workspaces.is_iceberg(c.format):
        return f"{name}.parquet"
    if c.format in ("delta", "lance"):                   # a folder is the table
        return f"{name}_{c.format}.zip"
    return f"{name}{FORMATS[c.format].extension}" if len(c.files) == 1 else f"{name}_{c.format}.zip"


def download(duck, c: Copy) -> bytes:
    """The copy's own file, or its folder as a .zip. Iceberg metadata holds this computer's absolute paths, so
    the folder is useless elsewhere: its current rows are written to one Parquet file instead."""
    if workspaces.is_iceberg(c.format):
        with tempfile.TemporaryDirectory(prefix="pg2lake-download-") as tmp:
            dest = Path(tmp) / "table.parquet"
            with duck.lock:
                duck.open_copies([(c.format, c.table)])
                duck.con.execute(f"COPY (SELECT * FROM {_view(c)}) TO '{dest}' (FORMAT parquet, COMPRESSION zstd)")
            return dest.read_bytes()
    if c.parts:
        found = {n: f"{c.path}/{n}" for n in c.parts}
        if len(found) == 1:
            return s3.read(*found.values())
        return _zip(c, found, s3.read)
    if c.format in ("delta", "lance"):
        files = [p for p in c.path.rglob("*") if p.is_file()]
    else:
        files = [p for p, _ in c.files]
        if len(files) == 1:
            return files[0].read_bytes()
    return _zip(c, {str(p.relative_to(c.path)): p for p in files}, Path.read_bytes)


def _zip(c: Copy, files: dict, read) -> bytes:
    """A .zip of {name in the copy's folder: where it is}, each read with `read`."""
    folder = re.sub(r"[^\w.-]", "_", c.table) + (".lance" if c.format == "lance" else "")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_STORED) as z:          # the formats are compressed already
        for name in sorted(files):
            z.writestr(f"{folder}/{name}", read(files[name]))
    return buf.getvalue()
