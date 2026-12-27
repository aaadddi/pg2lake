"""How much disk each format uses and how many files it makes, next to the source database.

  rows()     one row per table x format, from the pg2lake catalog (what was measured when writing)
  totals()   the same, added up over tables: one row per format
  report()   rows or totals with the source database first, ready to print or plot

Iceberg and Delta reuse the Parquet copy's data files, so registering them costs only metadata.
`shares_parquet_files` marks those rows: adding their data to Parquet's would count it twice.

Internally the source's own row still keys as `"postgres"` (REPORT_FIELDS, sorting, the
`smaller_than_postgres` ratio): that's an id, not something shown to a user. Its display `label`
is picked from `settings.kind` (_source_row), so a MySQL source reads "MySQL", not "Postgres".
"""

from .. import sources
from ..connection import workspaces
from ..connection.config import Settings
from ..query.runner import target_label
from . import catalog
from .formats import FORMATS

# What a report row holds, in display order.
REPORT_FIELDS = ["table", "format", "label", "rows", "data_files", "metadata_files", "total_files",
                 "data_bytes", "metadata_bytes", "total_bytes", "avg_file_bytes", "smaller_than_postgres",
                 "write_seconds", "shares_parquet_files", "options"]


def _ratio(pg_bytes: int | None, size: int) -> float | None:
    return round(pg_bytes / size, 2) if pg_bytes and size else None


def rows(settings: Settings, pg_sizes: dict[str, int] | None = None, ask_s3: bool = True) -> list[dict]:
    """One row per table x format from the catalog, plus Iceberg/Delta where registered and healthy.

    `pg_sizes` ({table: bytes}) gives the Postgres size to compare with; by default the size
    recorded with each conversion is used. Without `ask_s3`, Iceberg tables in S3 are left out: only S3 knows their size.
    """
    from .tableformats import REGISTRABLE, status

    out = []
    for c in catalog.current(settings.warehouse):
        pg_bytes = (pg_sizes or {}).get(c.source_table, c.pg_total_bytes)
        opts = []
        if c.options.get("sort_by"):
            opts.append("sorted by " + ", ".join(c.options["sort_by"]))
        if c.options.get("partition_by"):
            opts.append(f"{c.options['transform']}({c.options['partition_by']})")
        out.append({
            "table": c.source_table, "format": c.format, "label": FORMATS[c.format].label, "kind": "file format",
            "rows": c.rows, "data_files": c.data_files, "data_bytes": c.data_bytes,
            "avg_file_bytes": round(c.data_bytes / max(c.data_files, 1)),
            "metadata_files": c.metadata_files, "metadata_bytes": c.metadata_bytes,
            "write_seconds": round(c.write_seconds, 3),
            "smaller_than_postgres": _ratio(pg_bytes, c.data_bytes),
            "options": ", ".join(opts), "shares_parquet_files": False, "postgres_bytes": pg_bytes,
        })
        if c.format != "parquet":
            continue
        for tf in REGISTRABLE:
            st = status(settings, c.source_table, tf, ask_s3)
            if not st.ok:
                continue
            out.append({
                "table": c.source_table, "format": tf, "label": target_label(tf), "kind": "table format",
                "rows": c.rows, "data_files": st.data_files, "data_bytes": st.data_bytes,
                "avg_file_bytes": round(st.data_bytes / max(st.data_files, 1)),
                "metadata_files": st.metadata_files, "metadata_bytes": st.metadata_bytes,
                "write_seconds": round(st.register_seconds, 3) if st.register_seconds is not None else None,
                "smaller_than_postgres": _ratio(pg_bytes, st.data_bytes),
                "options": ("same files as Parquet; write time = register time" if st.shares_parquet
                            else "its own files (rewritten by doctor --apply)"),
                "shares_parquet_files": st.shares_parquet, "postgres_bytes": pg_bytes,
            })
    for workspace in workspaces.every(settings).values():
        out = _replicated(workspace, out, pg_sizes or {}, ask_s3)
    return out


def _replicated(settings: Settings, out: list[dict], pg_sizes: dict[str, int], ask_s3: bool) -> list[dict]:
    """Add the Iceberg tables one replication made, still updated or not: they have no conversion to be listed under.
    Their rows and size change, so both come from the table itself and Postgres's size is asked for now."""
    from .lakehouse import CDC_POSITION, CDC_SOURCE, get_catalog, table_stats, versions
    from .tableformats import status

    target = workspaces.target_of(settings)
    for t, place in versions(settings):
        if catalog.is_s3(place) and not ask_s3:
            continue
        props = get_catalog(settings).load_table((settings.namespace, t)).properties
        if CDC_SOURCE not in props:
            continue
        out = [r for r in out if (r["table"], r["format"]) != (t, target)]
        st = status(settings, t, "iceberg")
        if not st.ok:
            continue
        size = pg_sizes.get(t)
        if size is None:
            try:
                size = sources.table_stats(settings, t)["total_bytes"]
            except Exception:          # Postgres can't be reached: show the copy without the comparison
                pass
        out.append({
            "table": t, "format": target, "label": target_label(target), "kind": "table format",
            "rows": table_stats(settings, t)["rows"], "data_files": st.data_files, "data_bytes": st.data_bytes,
            "avg_file_bytes": round(st.data_bytes / max(st.data_files, 1)),
            "metadata_files": st.metadata_files, "metadata_bytes": st.metadata_bytes, "write_seconds": None,
            "smaller_than_postgres": _ratio(size, st.data_bytes),
            "options": "kept up to date by CDC" if CDC_POSITION in props else "made by CDC, no longer updated",
            "shares_parquet_files": False, "postgres_bytes": size,
        })
    return out


def _finish(r: dict) -> dict:
    """Add the totals a reader compares: data + metadata, in files and in bytes."""
    total = r["data_bytes"] + r["metadata_bytes"]
    return {**r, "total_files": r["data_files"] + r["metadata_files"], "total_bytes": total,
            "smaller_than_postgres": _ratio(r["postgres_bytes"], total)}


def _source_row(table: str, n_rows: int, size: int, kind: str) -> dict:
    """The source database's own row: no file counts, because its files don't map to tables
    the same way. Kept under the "postgres" id for sorting/filtering; `label` names the real kind."""
    return {"table": table, "format": "postgres", "label": f"{sources.LABELS[kind]} (table + indexes)",
            "rows": n_rows, "data_files": None, "metadata_files": None, "total_files": None, "data_bytes": size,
            "metadata_bytes": None, "total_bytes": size, "avg_file_bytes": None, "smaller_than_postgres": 1.0,
            "write_seconds": None, "shares_parquet_files": False, "options": "", "postgres_bytes": size}


def report(settings: Settings, table: str | None = None, ask_s3: bool = True) -> list[dict]:
    """Every format's copy of each table (or of `table`), smallest first, after the source's own row. `ask_s3`: see rows()."""
    by_table: dict[str, list[dict]] = {}
    for r in rows(settings, ask_s3=ask_s3):
        if table in (None, r["table"]):
            by_table.setdefault(r["table"], []).append(_finish(r))
    if table and not by_table:
        raise ValueError(f"No converted copies of {table}. Run `pg2lake convert {table} --formats all` first.")
    out = []
    for name, copies in by_table.items():
        size = next((r["postgres_bytes"] for r in copies if r["postgres_bytes"]), None)
        if size:
            out.append(_source_row(name, copies[0]["rows"], size, settings.kind))
        out += sorted(copies, key=lambda r: r["total_bytes"])
    return [{k: r[k] for k in REPORT_FIELDS} for r in out]


def totals(settings: Settings, ask_s3: bool = True) -> tuple[list[dict], dict[str, list[str]]]:
    """Formats added up over all converted tables: (rows, {format label: tables it lacks}).

    Only formats holding every table are added up. A format with fewer tables would look small
    just for having less in it, so it is reported as incomplete instead.
    """
    all_rows = report(settings, ask_s3=ask_s3)
    tables = {r["table"] for r in all_rows}
    by_fmt: dict[str, list[dict]] = {}
    for r in all_rows:
        by_fmt.setdefault(r["label"], []).append(r)
    out, missing = [], {}
    pg_total = sum(r["total_bytes"] for r in all_rows if r["format"] == "postgres")
    for label, rs in by_fmt.items():
        lacks = sorted(tables - {r["table"] for r in rs})
        if lacks:
            missing[label] = lacks
            continue
        t = {"table": f"all {len(tables)} tables", "format": rs[0]["format"], "label": label,
             "shares_parquet_files": any(r["shares_parquet_files"] for r in rs), "options": ""}
        for k in ("rows", "data_files", "metadata_files", "total_files", "data_bytes", "metadata_bytes",
                  "total_bytes", "write_seconds"):
            vals = [r[k] for r in rs if r[k] is not None]
            t[k] = sum(vals) if vals else None
        t["avg_file_bytes"] = round(t["data_bytes"] / t["data_files"]) if t["data_files"] else None
        t["smaller_than_postgres"] = _ratio(pg_total, t["total_bytes"])
        out.append({k: t[k] for k in REPORT_FIELDS})
    out.sort(key=lambda r: (r["format"] != "postgres", r["total_bytes"]))
    return out, missing
