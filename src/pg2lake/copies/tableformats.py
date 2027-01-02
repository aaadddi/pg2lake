"""Table formats: turn the Parquet copy of a table into an Iceberg or Delta table, without copying data.

  iceberg   PyIceberg add_files: new metadata (warehouse/<namespace>/<table>/metadata/) points at the
            Parquet files where they are.
  delta     delta-rs convert_to_deltalake: writes _delta_log/ into the Parquet folder (in place, like
            Databricks' CONVERT TO DELTA), with per-file row counts and min/max stats. delta-rs
            records no min/max for text columns, so Delta can't skip files on string filters
            (Iceberg can).
  lance     a Lance dataset already is a table format (versions, manifests); nothing to register.

Both Iceberg and Delta only take Parquet files (PyIceberg add_files and delta-rs read Parquet
footers), so they register the latest Parquet conversion. Both can share the same files.

Re-converting the Parquet copy replaces its files, often under the same names, so a registered
table's row counts and min/max would describe files that no longer exist: `status` checks each
file's size and that the registration points at the current Parquet conversion.
"""

import os
import shutil
import time
from dataclasses import dataclass
from dataclasses import replace as replace_fields
from pathlib import Path

from ..connection.config import Settings
from ..storage import iceberg_files
from . import catalog, date_limits, formats
from .export import PART_COL
from .layout import REPAIRED, of_conversion

TABLE_FORMATS = {
    "iceberg": "Iceberg",
    "delta": "Delta Lake",
    "lance": "Lance",
}
REGISTRABLE = ["iceberg", "delta"]
REGISTER_AS = "register_as"        # in Conversion.options: what was to be registered again over that copy


def _files_under(path: Path) -> tuple[int, int]:
    """(files, bytes) under a folder, e.g. a Delta table's _delta_log/."""
    files = [p for p in path.rglob("*") if p.is_file()] if path.exists() else []
    return len(files), sum(p.stat().st_size for p in files)


def parse_registrable(text: str) -> list[str]:
    """"iceberg,delta" or "all" -> table formats that can be registered; rejects other names."""
    from importlib.util import find_spec

    can = [n for n in REGISTRABLE if n != "delta" or find_spec("deltalake")]
    names = can if text.strip() == "all" else [t.strip() for t in text.split(",") if t.strip()]
    bad = [n for n in names if n not in REGISTRABLE]
    if bad:
        raise ValueError(f"Can register as {', '.join(REGISTRABLE)} or all, not {', '.join(bad)}")
    return names


def iceberg_metadata_refs(tbl) -> set[str]:
    """Metadata files an Iceberg table still uses: the current metadata.json and those in its
    log, the manifest list of each snapshot, and every manifest they list."""
    md = tbl.metadata
    refs = {tbl.metadata_location, *(e.metadata_file for e in md.metadata_log)}
    refs |= {snap.manifest_list for snap in md.snapshots}
    if md.snapshots:
        refs |= set(tbl.inspect.all_manifests().column("path").to_pylist())
    return {iceberg_files.plain(r) for r in refs}


def iceberg_metadata(tbl) -> tuple[int, int, int]:
    """(files, bytes, orphans) of an Iceberg table's metadata.

    Counts only what the table references (iceberg_metadata_refs). Any other file in the
    metadata folder is an orphan: for example the manifests of expired snapshots, until
    `pg2lake doctor --apply` removes them.
    """
    paths = iceberg_metadata_refs(tbl)
    there = iceberg_files.listing(tbl.metadata_location.rpartition("/")[0])
    present = [there[p] for p in paths if p in there]
    return len(present), sum(present), len(set(there) - paths)


def _parquet_conversion(settings: Settings, table: str) -> catalog.Conversion:
    """The latest Parquet conversion of `table`: the files every table format registers."""
    conv = catalog.current(settings.warehouse, table, "parquet")
    if not conv:
        raise ValueError(f"No Parquet copy of {table}. Run `pg2lake convert {table} --formats parquet` first.")
    return conv[0]


def _registered_iceberg(settings: Settings, table: str):
    """The Iceberg table that `register` made and that is there now, or None. Replication may have replaced it by one of its
    own, which has CDC_SOURCE or is kept elsewhere. Raises if its metadata can't be read."""
    from .lakehouse import CDC_SOURCE, get_catalog, versions

    place = dict(versions(settings)).get(table, "")
    if not place or catalog.is_s3(place) or not catalog.latest_registration(settings.warehouse, table, "iceberg"):
        return None
    if not Path(iceberg_files.plain(place)).resolve().is_relative_to(settings.warehouse.resolve()):
        return None
    tbl = get_catalog(settings).load_table((settings.namespace, table))
    return None if CDC_SOURCE in tbl.properties else tbl


def registered(settings: Settings, table: str) -> list[str]:
    """The table formats a new Parquet copy should be registered as: those the earlier copies were, also if that is stale
    or damaged now, or if registering the last copy failed and left no table behind."""
    from .lakehouse import versions

    try:
        iceberg = _registered_iceberg(settings, table) is not None
    except Exception:                                  # unreadable: register_again says so
        iceberg = True
    if not iceberg and table not in dict(versions(settings)):
        last = catalog.latest(settings.warehouse, table, "parquet")
        made = catalog.latest_registration(settings.warehouse, table, "iceberg")
        iceberg = bool(last and "iceberg" in last[0].options.get(REGISTER_AS, []) and made and made.conversion_id != last[0].id)
    delta = catalog.latest_registration(settings.warehouse, table, "delta") is not None
    return [name for name, there in (("iceberg", iceberg), ("delta", delta)) if there]


def register_again(settings: Settings, table: str, table_format: str) -> catalog.Registration:
    """register, for a conversion, where nobody asked to replace this table. So an Iceberg table that is there must certainly
    be one that `register` made: replication's can have older versions that would be lost."""
    from .lakehouse import versions

    if table_format == "iceberg" and table in dict(versions(settings)):
        try:
            ours = _registered_iceberg(settings, table) is not None
        except Exception as error:
            raise ValueError(f"its metadata can't be read ({type(error).__name__}), so it was left as it is. "
                             f"`pg2lake register {table}` replaces it") from error
        if not ours:
            raise ValueError(f"it was made by replication, so it was left as it is. `pg2lake register {table}` replaces it")
    return register(settings, table, table_format)


def repaired_table(settings: Settings, table: str):
    """The Iceberg table, if it was made from the current Parquet copy and has been rewritten since, as the doctor does. Else
    None. Its files are then its own, and registering again would throw them away."""
    try:
        tbl = _registered_iceberg(settings, table)
    except Exception:                                  # status() says what is wrong with it
        return None
    if tbl is None:
        return None
    now = status(settings, table, "iceberg")
    return tbl if now.ok and now.data_files and not now.shares_parquet else None


def _files_replaced(conv: catalog.Conversion) -> bool:
    """Whether the files of a Parquet copy aren't the ones this conversion wrote: one that was killed can have replaced them."""
    place = Path(conv.location)
    now, saved = formats.written(place), conv.options.get("written")
    if saved is None:                                  # recorded before 2027-01-02: always after its files were written
        replaced = any(t > conv.created_at * 1e9 for t in now)
    else:
        replaced = now != saved
    return replaced or formats.measure("parquet", place)["file_sizes"] != conv.file_sizes


def _keep(settings: Settings, table: str) -> catalog.Registration | None:
    """The registration of a repaired Iceberg table, with today's numbers; None if there is no such table. An error if the
    Parquet files aren't the recorded ones: a conversion that was killed has replaced them, so the table is out of date, but
    how the new files are laid out isn't known either."""
    if not repaired_table(settings, table):
        return None
    if _files_replaced(_parquet_conversion(settings, table)):
        raise ValueError(f"The last conversion of {table} was interrupted after it had replaced the Parquet files. Nothing was "
                         f"registered. Run `pg2lake convert {table}` first.")
    now = status(settings, table, "iceberg")
    return replace_fields(catalog.latest_registration(settings.warehouse, table, "iceberg"), location=now.location,
                          data_files=now.data_files, metadata_files=now.metadata_files, metadata_bytes=now.metadata_bytes,
                          kept=True)


def register(settings: Settings, table: str, table_format: str, replace: bool = False) -> catalog.Registration:
    """Register the latest Parquet copy of `table` as `table_format`, reusing its partitioning.

    An Iceberg table that the doctor repaired and that is still up to date is kept as it is (`kept` in the result), unless
    `replace` asks to go back to the files of the Parquet copy.
    """
    if table_format not in REGISTRABLE:
        raise ValueError(f"Can register as {', '.join(REGISTRABLE)}; {table_format!r} isn't one "
                         "(Lance datasets are already tables)")
    conv = _parquet_conversion(settings, table)
    if table_format == "iceberg" and not replace and (kept := _keep(settings, table)):
        return kept
    if catalog.is_s3(conv.location):
        raise ValueError(f"The Parquet copy of {table} is in S3. Iceberg and Delta tables can only be made from a copy on "
                         "this computer for now.")
    root = Path(conv.location)
    part_by, transform = conv.options.get("partition_by"), conv.options.get("transform")
    start = time.perf_counter()

    if table_format == "iceberg":
        from .lakehouse import register_table

        r = register_table(settings, table, source_dir=root, partition_by=part_by, transform=transform or "month",
                           layout=of_conversion(conv) if conv.options.get(REPAIRED) else None)
        seconds = time.perf_counter() - start
        location, files, meta_dir = r.metadata_location, r.files, None
        from .lakehouse import get_catalog

        n_meta, meta_bytes, _ = iceberg_metadata(get_catalog(settings).load_table((settings.namespace, table)))
    else:
        # delta-rs logs a warning per text column per file: it collects no min/max for strings.
        os.environ.setdefault("RUST_LOG", "error")
        try:
            from deltalake import DeltaTable, Field, Schema, convert_to_deltalake
        except ImportError:
            raise ImportError('Delta needs the delta extra: pip install "pg2lake[delta]"') from None

        log = root / "_delta_log"
        if log.exists():
            shutil.rmtree(log)  # re-register: start a fresh log over the current files
        partition = Schema([Field(PART_COL, "string")]) if part_by else None
        convert_to_deltalake(str(root), partition_by=partition, partition_strategy="hive" if part_by else None,
                             name=table, configuration=date_limits.delta_options(formats.parquet_files(root)))
        seconds = time.perf_counter() - start
        location, meta_dir = str(root), log
        files = len(DeltaTable(str(root)).file_uris())

    if meta_dir is not None:
        n_meta, meta_bytes = _files_under(meta_dir)
    return catalog.record_registration(settings.warehouse, catalog.Registration(
        source_table=table, table_format=table_format, conversion_id=conv.id, location=location,
        data_files=files, metadata_files=n_meta, metadata_bytes=meta_bytes, register_seconds=seconds,
    ))


@dataclass
class Status:
    """Health of one table format for one table, as status() found it.

    state: ok | not registered | stale (registered on an older Parquet conversion) |
    broken (files missing or resized); detail explains it in one sentence.
    """
    table_format: str
    state: str                 # "ok", "not registered", "stale", "broken" ("not converted" for lance; "in S3" if S3 wasn't asked)
    detail: str = ""
    location: str = ""
    data_files: int = 0
    data_bytes: int = 0
    shares_parquet: bool = False    # its data files are the Parquet copy's, not its own
    metadata_files: int = 0
    metadata_bytes: int = 0
    register_seconds: float | None = None
    versions: int | None = None

    @property
    def ok(self) -> bool:
        """True only for "ok": the only state engines are allowed to query."""
        return self.state == "ok"


def _changed(files: list[tuple[str, int]], tbl=None) -> tuple[int, int]:
    """(missing, different size) among (path, recorded size) pairs. `tbl` is the Iceberg table they are in."""
    if tbl is not None and catalog.is_s3(tbl.location()):
        now = iceberg_files.sizes(tbl, [path for path, _ in files])
        missing = sum(1 for path, _ in files if now[path] is None)
        return missing, sum(1 for path, size in files if now[path] not in (None, size))
    missing = changed = 0
    for path, size in files:
        p = Path(path.removeprefix("file://"))
        if not p.exists():
            missing += 1
        elif p.stat().st_size != size:
            changed += 1
    return missing, changed


def status(settings: Settings, table: str, table_format: str, ask_s3: bool = True) -> Status:
    """Is `table` usable as `table_format`? Every data file it references must still exist. Without `ask_s3`, one kept in
    S3 is only said to be there ("in S3").

    Never raises for a damaged table: unreadable metadata is "broken", so one bad table can't stop
    an engine from opening all the others.
    """
    if table_format not in TABLE_FORMATS:
        raise ValueError(f"Unknown table format {table_format!r}")
    if not ask_s3 and (place := _place_in_s3(settings, table, table_format)):
        return Status(table_format, "in S3", "not looked at: that would ask S3", location=place)
    try:
        return _status(settings, table, table_format)
    except ImportError as e:
        return Status(table_format, "not installed", f"{e.name} is not installed: "
                      f'pip install "pg2lake[{table_format}]"')
    except Exception as e:
        from ..storage import s3

        if why := s3.explain(e):
            return Status(table_format, "broken", why)
        return Status(table_format, "broken", f"metadata can't be read ({type(e).__name__}: {e}); register again")


def _place_in_s3(settings: Settings, table: str, table_format: str) -> str:
    """Where in S3 this table is kept; empty if it isn't. S3 isn't asked."""
    from .lakehouse import in_s3

    if table_format == "iceberg":
        return in_s3(settings).get(table, "")
    if table_format == "lance":
        return next((c.location for c in catalog.current(settings.warehouse, table, "lance") if catalog.is_s3(c.location)), "")
    return ""


def _status(settings: Settings, table: str, table_format: str) -> Status:
    reg = catalog.latest_registration(settings.warehouse, table, table_format) if table_format in REGISTRABLE else None
    s = Status(table_format, "not registered")
    orphans, tbl = 0, None

    if table_format == "iceberg":
        from pyiceberg.exceptions import NoSuchTableError

        from .lakehouse import CDC_SOURCE, get_catalog

        try:
            tbl = get_catalog(settings).load_table((settings.namespace, table))
        except NoSuchTableError:
            return s
        if CDC_SOURCE in tbl.properties:
            reg = None       # CDC wrote its files; they don't come from the Parquet copy
        files = (tbl.inspect.files().select(["file_path", "file_size_in_bytes"]).to_pylist()
                 if tbl.current_snapshot() else [])
        files = [(f["file_path"], f["file_size_in_bytes"]) for f in files]
        meta_dir = None
        s.metadata_files, s.metadata_bytes, orphans = iceberg_metadata(tbl)
        s.location, s.data_files, s.versions = tbl.metadata_location, len(files), len(tbl.metadata.snapshots)
    elif table_format == "delta":
        conv = catalog.current(settings.warehouse, table, "parquet")
        root = Path(conv[0].location) if conv else None
        if root is None or not (root / "_delta_log").exists():
            return s
        import pyarrow as pa
        from deltalake import DeltaTable

        dt = DeltaTable(str(root))
        adds = pa.table(dt.get_add_actions(flatten=True)).select(["path", "size_bytes"]).to_pylist()
        files = [(str(root / a["path"]) if not a["path"].startswith(("/", "file:")) else a["path"], a["size_bytes"])
                 for a in adds]
        meta_dir = root / "_delta_log"
        s.location, s.data_files, s.versions = str(root), len(files), dt.version() + 1
    elif table_format == "lance":
        conv = catalog.current(settings.warehouse, table, "lance")
        if not conv:
            return Status("lance", "not converted")
        import lance

        if catalog.is_s3(conv[0].location):
            from ..storage import s3

            place = conv[0].location
            s.location, s.state = place, "ok"
            s.versions = len(lance.dataset(place, storage_options=s3.lance_options(place)).versions())
            s.data_files, s.metadata_files, s.metadata_bytes = (conv[0].data_files, conv[0].metadata_files,
                                                                conv[0].metadata_bytes)
            s.detail = f"{s.versions} version(s); a Lance dataset is its own table format"
            return s
        ds = lance.dataset(conv[0].location)
        root = Path(conv[0].location)
        s.location, s.versions = str(root), len(ds.versions())
        s.data_files = len(list((root / "data").glob("*"))) if (root / "data").exists() else 0
        s.metadata_files, s.metadata_bytes = (sum(x) for x in zip(*[
            _files_under(root / d) for d in ("_versions", "_transactions", "_indices")]))
        s.state = "ok"
        s.detail = f"{s.versions} version(s); a Lance dataset is its own table format"
        return s
    else:
        raise ValueError(f"Unknown table format {table_format!r}")

    if meta_dir is not None:
        s.metadata_files, s.metadata_bytes = _files_under(meta_dir)
    missing, changed = _changed(files, tbl)
    current = catalog.current(settings.warehouse, table, "parquet")
    s.data_bytes = sum(size for _, size in files)
    s.shares_parquet = bool(current and files) and all(
        Path(f.removeprefix("file://")).is_relative_to(current[0].location) for f, _ in files)
    if missing or changed:
        s.state = "broken"
        s.detail = (f"{missing} of {len(files)} data files gone, {changed} changed size since registering; "
                    "register again")
    elif reg and current and reg.conversion_id != current[0].id:
        # Same file names, new files: the metadata's row counts and min/max describe the old ones,
        # so file skipping could return wrong results.
        s.state = "stale"
        s.detail = "the Parquet copy was re-converted after registering; register again"
    else:
        s.state = "ok"
        s.register_seconds = reg.register_seconds if reg else None
        s.detail = f"{len(files)} data files, {s.versions} snapshot(s)/version(s)"
        if orphans:
            s.detail += f"; {orphans} unreferenced metadata files (doctor --apply removes them)"
    return s
