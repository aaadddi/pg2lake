# pg2lake: project context

## Why this exists
Portfolio project for applying to data-infrastructure companies, first target **e6data** (Bengaluru; lakehouse
compute engine that runs SQL on open tables: Iceberg/Delta/Hudi). Also relevant to Onehouse, ClickHouse (PeerDB),
Databricks. Plan: build something close to their work, then send repo + numbers + short demo directly to their engineers.

## What it is
Postgres → Parquet → Iceberg, with layout done right, a proof the copy is identical, and a comparison UI.
Plain Postgres→Iceberg export is a crowded space (pg_lake, pg_parquet, Estuary, Supermetal), so the differentiators are:
1. **Healthy layout at write time**: target file size, partitioning, sorting.
2. **The doctor** (next): table health score + recommended fixes. This is the part with possible real users
   (teams self-managing Iceberg); the pipeline + UI are the demo harness that creates realistic tables and shows impact.
3. **Numbers**: naive export vs pg2lake export, Postgres vs lakehouse.

## Current state (v0.1, working)
- `pg2lake export | register | sync | verify | tables | ui` (see README.md)
- export: DuckDB postgres extension, `COPY ... (FILE_SIZE_BYTES, PARTITION_BY helper column __pg2lake_part)`
- register: PyIceberg `add_files` (metadata only), SQLite catalog in `./warehouse`, namespace = Postgres schema
- query: DuckDB views named like the Postgres tables over `iceberg_scan(metadata.json)`, so identical SQL runs on both
- verify: count + per-column sum/min/max/length/non-null; integers & decimals compared **exactly**
  (a float tolerance once hid a +1 change in a 22-billion sum)
- UI: Streamlit (`src/pg2lake/app.py`), Query tab (side-by-side, timings, result match) and Storage tab (sizes, file layout)
- doctor (`src/pg2lake/doctor.py`): `gather()` reads Iceberg metadata only → `diagnose()` (pure) scores 6 weighted checks
  (small files 30, deletes 20, sort 20, partitions 15, snapshots 10, manifests 5) → 0–100 + recommendations.
  Tests in `tests/test_doctor.py` (`uv run pytest`); bounds cross-checked against Parquet footers via DuckDB.
- Tested on Postgres 16, TPC-H SF 0.1: lakehouse ~7× smaller, analytics 3–8× faster, indexed point lookup Postgres ~70× faster

## Gotchas learned
- Iceberg file paths: use `f"file://{path}"`, not `Path.as_uri()` (`=` gets encoded to `%3D` and PyIceberg can't open it).
- Postgres `DATE_TRUNC` on a date returns timestamptz; presets cast to `DATE` so results match DuckDB.
- Monthly partitioning on small data → many sub-MB files. Prefer `--transform year` at SF ≤ 1.
- `generate_iceberg.py` and `sql/pg_to_paraquet.sql` are early manual experiments, superseded by the CLI.

## Local setup
Postgres in Docker: container `pg`, password `pg`, port 5432, TPC-H loaded via `sql/01_load_tpch.sql`.
Run: `uv sync`, `uv run pg2lake sync lineitem --partition-by l_shipdate --transform year --sort-by l_shipdate`,
`uv run pg2lake sync orders customer`, `uv run pg2lake ui`.

## Next (in order)
1. **Doctor** (report done): `--apply` to compact and expire snapshots; Doctor tab in the UI.
2. Naive vs smart export benchmark (`--target-file-size 1MB` with no sort as the "naive" baseline), before/after query times.
3. Incremental sync via `updated_at` watermark (new snapshot per batch).
4. Type-mapping report (`numeric` without precision, `jsonb`, arrays, `timestamptz`, enums).
5. MinIO (home server) for realistic object-storage latency; TPC-H SF 10 benchmarks.
6. Docker compose, 2-minute demo video, blog post "Postgres vs lakehouse, with numbers".

## Working style
- Validate claims with numbers; keep the honest counterexamples (Postgres wins point lookups).
- Every feature gets a check: fixtures with known answers, cross-check against PyIceberg/DuckDB metadata tables,
  results identical before/after any rewrite.
- Small, shippable steps; commit each working step.
