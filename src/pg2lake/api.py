"""The Python API: everything the command line does, on one object.

    import pg2lake

    lake = pg2lake.connect("postgresql://me@db.example.com:5432/shop", password="...")
    lake.tables()                                   # what is in the source database
    lake.convert("orders")                          # write a Parquet copy
    lake.register("orders")                         # Iceberg + Delta over the Parquet copy
    lake.storage("orders")                          # bytes and files per format, vs the source
    lake.verify("orders")                           # is every copy identical?
    lake.query("SELECT count(*) FROM orders")       # same SQL everywhere, timed and checked

Methods return plain lists of dicts, so `pandas.DataFrame(lake.storage())` just works.
The source database is only ever read, with one exception: lake.cdc().init() creates a publication and
a replication slot in Postgres, and drop() removes them.
"""

from pathlib import Path

from . import sources
from .connection.config import Settings, describe, make_settings
from .copies import dropped


def connect(url: str | None = None, *, password: str | None = None, schema: str | None = None,
            home: str | Path | None = None, kind: str | None = None) -> "Lake":
    """Connect to a source database and return its Lake. Fails here if it can't be reached.

    url       postgresql://user:password@host:5432/dbname?sslmode=require, or mysql://user@host:3306/db,
              or a "host=... dbname=..." key=value string (default: PG2LAKE_PG_DSN, then pg2lake.toml)
    password  given separately, it needs no percent-encoding. PGPASSWORD and ~/.pgpass work too
              (Postgres only).
    schema    schema (Postgres) or database (MySQL) to read (default "public"; for MySQL, the one in the URL)
    home      folder for the copies and catalogs (default: pg2lake-data/<host>-<db>-<schema>-<id>/)
    kind      "postgres" (default) or "mysql"
    """
    lake = Lake(make_settings(url, password, schema, home, kind))
    lake.tables()
    return lake


class Lake:
    """One source schema and the copies made from it. Create it with pg2lake.connect()."""

    def __init__(self, settings: Settings):
        self.settings = settings
        self._engines: dict = {}
        self._copies: tuple | None = None         # the versions the engines were opened with
        dropped.clean(settings).tell()

    def __repr__(self) -> str:
        return f"<pg2lake.Lake {describe(self.settings)} schema={self.settings.schema!r} home={str(self.settings.home)!r}>"

    def __enter__(self) -> "Lake":
        return self

    def __exit__(self, *_) -> None:
        self.close()

    def close(self) -> None:
        """Release the query engines. The copies stay on disk."""
        for e in self._engines.values():
            e.close()
        self._engines = {}

    def _open(self, engines) -> dict:
        """The requested engines, opened on first use and again after the copies change, also if another process changed
        them, such as `pg2lake cdc run`: an open engine keeps showing the version it was opened with."""
        from .copies import catalog, lakehouse
        from .query.engines import open_engines, pick

        copies = (lakehouse.every_version(self.settings),
                  [(c.format, c.source_table, c.location, c.created_at) for c in catalog.current(self.settings.warehouse)])
        if copies != self._copies:
            self.close()
            self._copies = copies
        for name in pick(engines):
            if name not in self._engines:
                self._engines.update(open_engines(self.settings, [name]))
        return {n: self._engines[n] for n in pick(engines)}

    def _targets(self, tables: str | list[str] | None) -> list[str]:
        if tables is None:
            return self.tables()
        return [tables] if isinstance(tables, str) else list(tables)

    # ---- source

    def schemas(self) -> list[str]:
        """Schemas (or, for MySQL, databases) in this source that hold tables."""
        return sources.list_schemas(self.settings)

    def tables(self) -> list[str]:
        """Tables in the connected schema."""
        return sources.list_tables(self.settings)

    # ---- copies

    def convert(self, tables: str | list[str] | None = None, formats: str | list[str] = "parquet", *,
                target_file_size: str | None = None, partition_by: str | None = None, transform: str | None = None,
                sort_by: str | list[str] | None = None, folder: str = "") -> list[dict]:
        """Copy tables (default: all) into files. `formats` can only be "parquet". `folder` is where to
        keep the copies: a full path or "s3://bucket/folder", by default where they are now, or the project's out folder.

        Files are 256MB and partitions monthly unless you say otherwise. Without partition_by and sort_by, a copy keeps the
        layout table maintenance gave its Iceberg table; "none" asks for no partitions or no sorting. Iceberg and Delta tables made
        from the previous copy are registered again: see "registered" and "not_registered" in the result."""
        from dataclasses import asdict

        from .copies.export import export_table
        from .copies.formats import parse_formats

        fmts = parse_formats(formats if isinstance(formats, str) else ",".join(formats))
        sort = [sort_by] if isinstance(sort_by, str) else sort_by
        out = []
        for t in self._targets(tables):
            for f in fmts:
                out.append(asdict(export_table(self.settings, t, fmt=f, target_file_size=target_file_size,
                                               partition_by=partition_by, transform=transform, sort_by=sort, folder=folder)))
        self.close()   # engines hold views over the previous copies
        return out

    def register(self, tables: str | list[str] | None = None, table_formats: str | list[str] = "all", *,
                 replace: bool = False) -> list[dict]:
        """Make Iceberg and/or Delta tables over the Parquet copies (metadata only, no data copied). An up-to-date Iceberg
        table that table maintenance repaired is kept ("kept" in the result), unless `replace` is set."""
        from dataclasses import asdict

        from .copies.tableformats import parse_registrable, register

        tfs = parse_registrable(table_formats if isinstance(table_formats, str) else ",".join(table_formats))
        out = [asdict(register(self.settings, t, tf, replace)) for t in self._targets(tables) for tf in tfs]
        self.close()
        return out

    def cdc(self, replication: str = "main"):
        """Keep Iceberg copies up to date from Postgres's log: check, init, run_once, start, drop (see cdc.CDC). There can be
        several, for example the same tables in two places: give each a name. Those of one called "backup" are the target
        "iceberg@backup"."""
        from .cdc import CDC
        from .connection.workspaces import workspace

        return CDC(workspace(self.settings, replication))

    def replications(self) -> list[dict]:
        """Every replication that is set up: name, tables, destination, folder, status, last run, log held in Postgres."""
        from dataclasses import asdict

        from .cdc.replications import listing

        found, problem = listing(self.settings)
        return [asdict(r) | ({"error": r.error or problem}) for r in found]

    def storage(self, table: str | None = None) -> list[dict]:
        """Bytes and number of files per format next to Postgres, per table (see storage.report)."""
        from .copies.disk_use import report

        return report(self.settings, table)

    # ---- checks and queries

    def verify(self, tables: str | list[str] | None = None, engines: str | list[str] = "duckdb",
               timeout_s: float = 60, targets: list[str] | None = None) -> list[dict]:
        """Compare every copy with the source: one dict per table x engine x copy, with `ok` and `detail`.
        `targets` limits it to some copies, such as ["parquet", "iceberg"]: only those are read, so S3 isn't used for others.

        `status` is matched, outdated (the copy is intact, but the source changed after it was made, or without logging it), different, failed (it
        couldn't be checked) or waiting. A replicated table is first brought up
        to date and then compared at one moment: `position` in the database's log, `version` of the Iceberg table. If that
        takes over `timeout_s` seconds, its status is waiting: try again. `location` is the copy's folder. Every result is saved: see checks()."""
        from .copies.details import locations
        from .query.runner import all_keys, split_key, target_label, verify_all

        eng = self._open(engines)
        have = {t for e in eng.values() for ts in e.targets.values() for t in ts}
        wanted = sorted(have) if tables is None else self._targets(tables)
        out = [{"table": name.split(".", 1)[1], "target": f"{name.split('.', 1)[0]} ({e.label})", "ok": False,
                "status": "failed", "detail": why, "position": "", "version": None,
                "location": locations(self.settings, name.split(".", 1)[1]).get(name.split(".", 1)[0], "")} for e in eng.values() for name, why in e.problems.items()
               if (name.split(".", 1)[1] in wanted or tables is None)
               and (targets is None or name.split(".", 1)[0] in targets)]
        for t in wanted:
            if t not in have and not any(r["table"] == t for r in out):
                raise ValueError(f"No converted copies of {t}. Convert it first.")
            where = locations(self.settings, t)
            out += [{"table": t, "target": target_label(r.key), "ok": r.ok, "status": r.status, "detail": r.detail,
                     "position": r.position, "version": r.version, "location": where.get(split_key(r.key)[1], "")}
                    for r in verify_all(
                        self.settings, eng, t, [k for k in all_keys(eng, t) if targets is None or split_key(k)[1] in targets],
                        timeout_s)]
        return out

    def checks(self, table: str | None = None, limit: int | None = None) -> list[dict]:
        """Saved results of verify, newest first: table, status, checked_at, seconds, position, version, and `copies` with
        the target, status, message and location of each."""
        from .query.runner import target_label
        from .verify import checks

        return [{"table": c.table, "status": c.status, "checked_at": c.checked_at, "seconds": c.seconds,
                 "position": c.position, "version": c.version,
                 "copies": [{"target": target_label(r["key"]), "status": r["status"], "message": r["message"],
                             "location": r.get("location", "")}
                            for r in c.results]}
                for c in checks.history(self.settings.warehouse, table, limit)]

    def query(self, sql: str, engines: str | list[str] = "duckdb", targets: list[str] | None = None,
              runs: int = 3) -> list[dict]:
        """Run one SELECT on Postgres and on every copy: timings and whether each result matches."""
        from .query.compare import check_sql
        from .query.runner import all_keys, run_all, split_key, summary_rows

        eng = self._open(engines)
        keys = [k for k in all_keys(eng) if targets is None or split_key(k)[1] in targets]
        return summary_rows(run_all(self.settings, eng, check_sql(sql), keys, runs=runs))

    def sql(self, sql: str, target: str = "parquet", engine: str = "duckdb") -> list[dict]:
        """Run one SELECT on a single copy and return its rows (up to 10,000)."""
        eng = self._open(engine)[engine]
        if target not in eng.targets:
            raise ValueError(f"No {target} copies readable by {engine}; available: {', '.join(eng.targets) or 'none'}")
        r = eng.run(sql, target, runs=1)
        if r.error:
            raise RuntimeError(r.error)
        return [dict(zip(r.columns, row)) for row in r.rows]

    def maintenance(self, table: str, replication: str = "main", **options) -> dict:
        """Health score, checks and recommendations for an Iceberg table (see maintenance.health.diagnose)."""
        from .connection.workspaces import workspace
        from .copies import lakehouse
        from .maintenance import health

        tbl = lakehouse.open_table(workspace(self.settings, replication), table)
        return health.diagnose(health.gather(tbl, name=table), **options).to_dict()

    def doctor(self, table: str, replication: str = "main", **options) -> dict:
        """The old name of `maintenance`. It works until the first release on PyPI."""
        import warnings

        warnings.warn("lake.doctor() is now lake.maintenance(); the old name will be removed", FutureWarning, stacklevel=2)
        return self.maintenance(table, replication, **options)
