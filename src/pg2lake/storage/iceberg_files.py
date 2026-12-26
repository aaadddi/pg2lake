"""The files of an Iceberg table, on this computer or in S3.

PyIceberg writes addresses: file:///folder/x or s3://bucket/folder/x. The rest of pg2lake uses plain paths for files
on this computer; an address in S3 stays as it is (`plain`).
"""

from pathlib import Path

from pyiceberg.io.pyarrow import PyArrowFileIO

from ..copies.catalog import is_s3


class TableIO(PyArrowFileIO):
    """PyIceberg's own file access, but with pg2lake's S3 login, which is renewed while a long commit runs."""

    def __init__(self, properties=None):
        """PyIceberg keeps the first S3 client it makes. s3.filesystem() keeps one per login instead."""
        super().__init__(properties or {})
        kept = self.fs_by_scheme
        self.fs_by_scheme = lambda scheme, netloc=None: (
            self._initialize_s3_fs(netloc) if scheme == "s3" else kept(scheme, netloc))

    def _initialize_s3_fs(self, netloc: str | None):
        """The S3 client for a bucket."""
        from . import s3

        return s3.filesystem(f"{s3.PREFIX}{netloc}")


def plain(uri: str) -> str:
    """file:///a/b -> /a/b; an address in S3 is returned as it is."""
    return uri.removeprefix("file://")


def let_read(con, uri: str) -> str:
    """plain(uri), after letting a DuckDB connection read it if it is in S3."""
    if is_s3(uri):
        from . import s3

        s3.attach(con, uri)
    return plain(uri)


def sizes(tbl, paths) -> dict[str, int | None]:
    """{path: bytes} for these plain paths of a table's files; None for a file that is gone. In S3, one listing of the
    table's folder instead of a request per file."""
    if is_s3(tbl.location()):
        there = listing(tbl.location())
        return {p: there.get(p) for p in paths}
    return {p: Path(p).stat().st_size if Path(p).exists() else None for p in paths}


def listing(folder: str) -> dict[str, int]:
    """{plain path: bytes} of every file below a folder; {} if it doesn't exist."""
    if is_s3(folder):
        from . import s3

        return {f"{folder}/{name}": size for name, size in s3.files(folder).items()}
    root = Path(plain(folder))
    return {str(p): p.stat().st_size for p in root.rglob("*") if p.is_file()} if root.exists() else {}


def remove(folder: str, paths) -> None:
    """Delete these plain paths, all below `folder`."""
    if is_s3(folder):
        from . import s3

        s3.delete(folder, [p.removeprefix(f"{folder}/") for p in paths])
    else:
        for p in paths:
            Path(p).unlink()


def remove_table(location: str) -> None:
    """Delete a table's own files in S3: data/ and metadata/. Anything else in its folder stays."""
    from . import s3

    for part in ("data", "metadata"):
        s3.delete_folder(f"{location}/{part}")
    if not s3.files(location):
        s3.delete_folder(location)          # the empty entry pyarrow leaves
