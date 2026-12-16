# pg2lake: project context

## Why this exists
Portfolio project for applying to data-infrastructure companies, first target **e6data** (Bengaluru; lakehouse
compute engine that runs SQL on open tables: Iceberg/Delta/Hudi). Also relevant to Onehouse, ClickHouse (PeerDB),
Databricks. Plan: build something close to their work, then send repo + numbers + short demo directly to their engineers.

## What it is
Postgres → Parquet → Iceberg, with layout done right, a proof the copy is identical, and a comparison UI.
Plain Postgres→Iceberg export is a crowded space (pg_lake, pg_parquet, Estuary, Supermetal), so the differentiators are:
1. **Healthy layout at write time**: target file size, partitioning, sorting.
2. **The doctor**: table health score + recommended fixes. This is the part with possible real users
   (teams self-managing Iceberg); the pipeline + UI are the demo harness that creates realistic tables and shows impact.
3. **Numbers**: naive export vs pg2lake export, Postgres vs lakehouse.

## Current state (v0.1, working)
- `pg2lake export | register | sync | verify | tables | ui` (see README.md)
- export: DuckDB postgres extension, `COPY ... (FILE_SIZE_BYTES, PARTITION_BY helper column __pg2lake_part)`
- register: PyIceberg `add_files` (metadata only), SQLite catalog in `./warehouse`, namespace = Postgres schema
- query: DuckDB views named like the Postgres tables over `iceberg_scan(metadata.json)`, so identical SQL runs on both
- verify: count + per-column sum/min/max/length/non-null; integers & decimals compared **exactly**
  (a float tolerance once hid a +1 change in a 22-billion sum)
- doctor (`src/pg2lake/doctor.py`): `gather()` reads Iceberg metadata only → `diagnose()` (pure) scores 6 weighted checks
  (small files 30, deletes 20, sort 20, partitions 15, snapshots 10, manifests 5) → 0–100 + recommendations.
  Tests in `tests/test_doctor.py` (`uv run pytest`); bounds cross-checked against Parquet footers via DuckDB.
- Phase 1 done: `pg2lake convert --formats all` writes Parquet/ORC/Avro/Vortex/Lance/Arrow IPC to `out/<format>/<table>`
  (Parquet moved from `out/<table>`), recorded in `warehouse/pg2lake.db` (`catalog.py`); `lakehouse.connect_all()` gives one
  DuckDB connection with a schema per target (`orc.lineitem`, `iceberg.lineitem`, ...), switch with `SET search_path`.
  Known type changes live in `formats.TYPE_CHANGES`; `tests/test_formats.py` round-trips every format exactly.
- Phase 2 (UI part) done: `runner.run_all()` runs a query on Postgres + chosen targets (warm-up run kept apart as
  `RunResult.cold`, then N runs → median/min/p95, match vs Postgres). UI tabs: Query (all targets), Formats (convert,
  catalog, verify), Iceberg layout. Writes are atomic (temp folder, swapped in on success). `pg2lake query` (CLI twin of the
  Query tab; `--format markdown|json|csv`, exit 1 on mismatch). Phase 2 complete.
- Phase 3 done: `tableformats.py` registers the Parquet copy as Iceberg (add_files) and Delta (delta-rs in-place
  convert, `_delta_log/` inside the Parquet folder), both on the same files; Lance is its own table format.
  `status()` = ok / not registered / stale (registered on an older Parquet conversion) / broken (files gone or
  resized); broken/stale tables are left out of `connect_all`. Registrations are in `warehouse/pg2lake.db`.
- Phase 4 done: `engines.py` has a DuckDB engine (`connect_all`) and a ClickHouse engine (chDB, embedded): a database
  per target with views over `file(...)` / `icebergLocal(...)`. Runner keys are `parquet` (DuckDB) or
  `clickhouse:parquet`; `unsupported_keys` lists pairs an engine can't read (ClickHouse: Lance, Vortex, Delta).
  `pg2lake query/verify --engines`, UI Engines picker, chart coloured by engine. Tests in `tests/test_engines.py`.
- Phase 5 done: `SparkEngine` = Spark 4.1 in Docker (`docker compose up -d spark`, container `pg2lake-spark`),
  reached over Spark Connect (`pyspark-client`, no Java on host). Offered only when port 15002 answers. Reads
  Parquet/ORC/Avro/Iceberg (metadata.json path)/Delta; temp views with the plain table names are re-pointed per target.
  Tests in `tests/test_spark.py` skip when the container is down.
- Phase 6 done: `benchmark.py` runs every preset × engine × target (`runner.run_all` per query) and collects storage
  (catalog conversions + Iceberg/Delta metadata) and environment; saved as JSON in `pg2lake.db` table `benchmarks`.
  `pg2lake bench` exports to `benchmarks/<timestamp>/`; the UI Compare tab shows storage charts, a heatmap, and downloads.
- Phase 7 done: small-files check also counts files that exist only because partitions are tiny (84 one-per-month
  files: 90 → 60). `maintenance.py` = `plan()` (pure, `--dry-run`) + `apply()`: rewrite (scan with deletes applied,
  sort, one transaction: coarser spec + sort order + properties + overwrite), expire, remove orphans in the table's own
  `data/` and `metadata/` only. Fingerprint before/after; on difference, drop + `register_table(old metadata.json)`.
  Results in `pg2lake.db` table `maintenance`. Re-register deletes `data/`. UI Doctor tab (replaced Iceberg layout).
  SF1 result: 60 → 100, 84 → 7 files, but local queries not faster (honest; small files hurt on object storage).
- Phase 8 done (2026-12-16, new direction: a pip library for anyone's Postgres): `api.py` (`pg2lake.connect()` → `Lake`),
  `config.make_settings(url, password, schema, home)`, `--url/-W/--schema/--home` on every command, UI connection form
  (session only). Each database gets `pg2lake-data/<slug>/`; the local Docker default keeps `./out` + `./warehouse`.
  `catalog.claim` stops two databases sharing a folder. `storage.py` + Storage tab: size and file counts. UI tabs: Query,
  Storage, Benchmark (was Compare), Convert (was Formats), Doctor. Optional packages are extras: import them lazily.
- Tested on Postgres 16, TPC-H SF 0.1: lakehouse ~7× smaller, analytics 3–8× faster, indexed point lookup Postgres ~70× faster

Design docs live in `docs/` (architecture, formats, engines, verification); keep them in step with the code.

## Gotchas learned
- Iceberg file paths: use `f"file://{path}"`, not `Path.as_uri()` (`=` gets encoded to `%3D` and PyIceberg can't open it).
- Postgres `DATE_TRUNC` on a date returns timestamptz; presets cast to `DATE` so results match DuckDB.
- Monthly partitioning on small data → many sub-MB files. Prefer `--transform year` at SF ≤ 1.
- DuckDB 2.0: an unfinished result (`fetchone`/`fetchmany`) blocks the next statement on that connection: use
  `fetchall()` or `result.abort()`. Relations have no `fetchone()`. Use `con.sql(q).to_arrow_reader(n)` for batches.
- ORC and Arrow IPC are pyarrow datasets registered on the connection: invisible from `con.cursor()`.
- DuckDB COPY reuses file names (`data_0.parquet`), so "files exist" is not enough to trust old table metadata:
  compare sizes and the conversion id.
- delta-rs `convert_to_deltalake` wants `deltalake.Schema`, not a pyarrow schema, and records no min/max for strings.
- Delta exposes hive partition folders as a column: views do `SELECT * EXCLUDE (__pg2lake_part)`.
- Delta checkpoints are `.parquet` inside `_delta_log/`: use `formats.parquet_files()`, never a bare `**/*.parquet` glob.
- chDB: one embedded server per process, bound to the first session's path, so all ClickHouse engines share one
  session (`engines._ch_session`) and drop/recreate their databases. `icebergLocal` only reads paths inside the
  process's *current* directory (user_files_path is ignored), so chDB calls run under `_fs_root()` (chdir "/");
  `config._START_DIR` keeps settings from following that. Use `ArrowStream` output, not `Arrow` (that's the IPC file format).
- ClickHouse picks the Iceberg metadata.json by version number, so `register_table` deletes the dropped table's
  metadata folder (otherwise two `00001-*.metadata.json` clash), and views pin `iceberg_snapshot_id`.
- ClickHouse `file()` turns hive folders into a column: views use `use_hive_partitioning = 0` and a
  `__pg2lake_part=*/*.parquet` glob (which also skips `_delta_log/`).
- Spark container sees only this repo's `out/` + `warehouse/`, mounted at the same absolute paths (Iceberg stores
  absolute `file://` paths). Spark tests therefore write to `out/pg2lake-test-<pid>/`, not tmp, and delete it.
- Spark needs `spark.sql.ansi.doubleQuotedIdentifiers=true` for Postgres-style `"quoted"` identifiers, `AS alias`
  on subqueries, and its AVG(decimal) keeps only scale+4 (`compare.COMPUTED_DECIMAL_MIN_SCALE`).
- PyIceberg writes to partitioned tables with year/month/day transforms need the `pyiceberg-core` extra.
  `tbl.overwrite` makes two snapshots (delete + append). PyIceberg has no compaction API; expire_snapshots removes
  metadata only, never files, so orphan removal is ours.
- Spark only sees `out/`/`warehouse/` of this repo: `SparkEngine` checks `docker inspect` mounts and lists copies
  elsewhere (e.g. a `PG2LAKE_OUT` scratch home) as problems instead of failing at query time.
- Real schemas break what TPC-H doesn't: `export.portable_columns` casts uuid/enum/time/interval to text and arrays to
  JSON; `numeric` without precision is DOUBLE in DuckDB. All sessions run in UTC. ClickHouse `LENGTH` counts bytes: use
  `CHAR_LENGTH`. Postgres `SUM(real)` is single precision. Quote every identifier. Test with `PG2LAKE_TEST_PG` set.
- DuckDB's Postgres connection errors contain the whole DSN with password: `config.redact`. Never print `pg_dsn`.
- `generate_iceberg.py` and `sql/pg_to_paraquet.sql` are early manual experiments, superseded by the CLI.

## Local setup
Postgres in Docker: container `pg`, password `pg`, port 5432, TPC-H loaded via `sql/01_load_tpch.sql`.
Run: `uv sync`, `uv run pg2lake sync lineitem --partition-by l_shipdate --transform year --sort-by l_shipdate`,
`uv run pg2lake sync orders customer`, `uv run pg2lake ui`.

## Next (in order)
Scope agreed 2026-12-14, see **SCOPE.md**: convert Postgres tables into six file formats (Parquet, ORC, Avro, Vortex,
Lance, Arrow IPC), register them (one pg2lake catalog + Iceberg/Delta/Lance table formats), run the same query on every
format × engine (DuckDB, ClickHouse via chDB, Spark) with N runs → median/min/p95 and result match vs Postgres, and
record files/metadata/time metrics. Phases 1–8 are done. Next: publish to PyPI
(licence needed), then CDC (SCOPE.md, phase 9). Later: MinIO/S3 storage, naive-vs-smart export benchmark.

## Working style
- Validate claims with numbers; keep the honest counterexamples (Postgres wins point lookups).
- Every feature gets a check: fixtures with known answers, cross-check against PyIceberg/DuckDB metadata tables,
  results identical before/after any rewrite.
- Small, shippable steps; commit each working step.
