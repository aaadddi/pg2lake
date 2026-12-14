# pg2lake

Move Postgres tables into a healthy [Apache Iceberg](https://iceberg.apache.org/) lakehouse, prove the copy is identical, and compare the two side by side.

```
Postgres ──convert──▶ Parquet · ORC · Avro · Vortex · Lance · Arrow IPC     (sized, partitioned, sorted)
                         │
                         └─register──▶ Iceberg · Delta    (metadata only, on the same Parquet files)

same SQL on Postgres + DuckDB · ClickHouse (chDB) · Spark (Docker) → results checked, median/min/p95
```

Postgres stays the system of record for the app. The lakehouse copy is for analytics: it is several times smaller, and scans and aggregations run several times faster, without loading the production database.

## Quick start

Requirements: Python 3.12+, [uv](https://docs.astral.sh/uv/), Docker.

```bash
# 1. Postgres with sample data (TPC-H)
docker run -d --name pg -e POSTGRES_PASSWORD=pg -p 5432:5432 postgres:17
duckdb < sql/01_load_tpch.sql
docker exec -i pg psql -U postgres < sql/03_postgres_indexes.sql

# 2. Postgres → Parquet → Iceberg, then verify the copy
uv sync
uv run pg2lake sync lineitem --partition-by l_shipdate --transform year --sort-by l_shipdate --as all
uv run pg2lake sync orders customer --as all

# 3. Compare
uv run pg2lake tables
uv run pg2lake ui
```

## Commands

| Command | What it does |
|---|---|
| `pg2lake export TABLE... [--target-file-size 256MB] [--partition-by COL --transform year\|month\|day\|identity] [--sort-by COL1,COL2]` | Postgres → Parquet in `out/<table>/`, with layout decisions: file size, partitioning, sort order. |
| `pg2lake register TABLE... [--as iceberg,delta\|all]` | The Parquet copy → Iceberg and/or Delta table, reusing its partitioning. Metadata only: the Parquet files are not copied or rewritten, and both table formats share them. |
| `pg2lake convert TABLE... --formats parquet,orc,avro,vortex,lance,arrow\|all [--sort-by COL] [--target-file-size 256MB]` | Postgres → each file format in `out/<format>/<table>/`, recorded in the pg2lake catalog with files, bytes, metadata and write time. (`export` is the same command; partitioning applies to Parquet only.) |
| `pg2lake query "SQL" \| --preset NAME \| --file PATH [--targets parquet,orc,...] [--engines duckdb,clickhouse,spark] [--runs N] [--format table\|markdown\|json\|csv]` | Runs one query on Postgres and on every engine × converted copy: a separate first run, then N timed runs → median, min, p95, and whether each result matches Postgres. Pairs an engine can't read are listed as "not supported" with the reason. Exits 1 on any mismatch or error. `--list-presets` shows the example queries. |
| `pg2lake catalog [TABLE] [--history]` | Every converted dataset: rows, data files and bytes, metadata files and bytes, write time, size vs Postgres. |
| `pg2lake sync TABLE... [--as ...] [layout options]` | Convert to Parquet + `register` + `verify`. |
| `pg2lake verify [TABLE...] [--formats ...] [--engines ...]` | Checks every copy (each file format, Iceberg and Delta), as read by every engine, matches Postgres: row count, and per column the sum (exact for integers and decimals), min/max, total text length and non-null count. Exits non-zero on any difference. |
| `pg2lake tables` | Size in Postgres vs the lakehouse, file count, partitioning. |
| `pg2lake doctor [TABLE...] [--sort-key COL] [--json]` | Health score 0–100 for each lakehouse table, from Iceberg metadata only, with recommended fixes (see below). |
| `pg2lake ui` | The comparison interface (Streamlit). |

## Table formats

Iceberg and Delta are metadata over the Parquet copy: `pg2lake register` writes no data, and both
point at the very same Parquet files. Both take Parquet only (PyIceberg `add_files` and delta-rs read
Parquet footers). A Lance dataset is already a table format (versions, manifests), so it needs no
registration.

| | Iceberg | Delta Lake |
|---|---|---|
| how | PyIceberg `add_files` | delta-rs `convert_to_deltalake`, in place (like `CONVERT TO DELTA`) |
| metadata lives in | `warehouse/<namespace>/<table>/metadata/` | `_delta_log/` inside the Parquet folder |
| lineitem SF 1 (7 files, partitioned by year) | 5 files, 17.2 KB, 0.48 s | 1 file, 9.0 KB, 0.09 s |
| min/max stats for text columns | yes | **no**: delta-rs records none, so string filters can't skip files |
| read by | DuckDB `iceberg_scan` | DuckDB `delta_scan` |

Re-converting the Parquet copy replaces its files, often under the **same names**, so an earlier
registration's row counts and min/max would describe files that no longer exist (and file skipping
could give wrong answers). `pg2lake catalog`, `verify`, the query runner and the UI check each
registered table: every file must exist with the recorded size, and the registration must point at
the current Parquet conversion. Otherwise the table is shown as stale or broken and left out until
registered again. Dropping an Iceberg table leaves its old metadata files behind (purging would also
delete the shared data), so those are reported as orphans.

## File formats

| Format | DuckDB reads it via | Type changes on the way back (values identical) |
|---|---|---|
| Parquet | `read_parquet` | none |
| ORC | `pyarrow.dataset` (DuckDB has no ORC reader) | timestamps become nanosecond (`TIMESTAMP_NS`) |
| Avro | `read_avro` | `SMALLINT` → `INTEGER`; `TIMESTAMPTZ` → naive UTC `TIMESTAMP` (DuckDB can't read `local-timestamp-micros`) |
| Vortex | `read_vortex` | none |
| Lance | `lance` extension | none |
| Arrow IPC / Feather | `pyarrow.dataset` (no DuckDB reader) | none |

Timings for ORC and Arrow IPC include pyarrow's scan. Avro write times measure fastavro, which encodes one row
at a time in Python. Files can only roll over between batches (~130k rows), so very small targets give larger files.

TPC-H SF 1, sorted by `l_shipdate`, 256 MB target, all copies verified against Postgres:

| lineitem (6M rows) | Parquet | ORC | Vortex | Avro | Arrow IPC | Lance |
|---|---|---|---|---|---|---|
| size | 140.8 MB | 151.4 MB | 160.7 MB | 226.2 MB | 228.9 MB | 268.4 MB |
| vs Postgres | 6.7× smaller | 6.2× | 5.8× | 4.1× | 4.1× | 3.5× |
| write time | 1.9 s | 5.0 s | 7.3 s | 90.2 s | 4.4 s | 4.7 s |

### Query times (TPC-H Q6, SF 1, 5 runs after a first run)

`uv run pg2lake query --preset q6 --runs 5 --format markdown`. Every engine × target returned the same result as
Postgres. DuckDB and ClickHouse (chDB) are embedded in the same process; Spark 4.1 runs in Docker and is reached over
Spark Connect. All three read the same files.

| target | DuckDB ms | ClickHouse ms | Spark ms |
|---|---:|---:|---:|
| Vortex | **1.6** | not supported | not supported |
| Parquet | **3.7** | 6.8 | 106.5 |
| Delta Lake (Parquet) | **4.6** | not supported | 152.4 |
| Iceberg (Parquet) | **5.3** | 8.7 | 121.8 |
| Arrow IPC / Feather | **24.4** (via pyarrow) | 45.5 | not supported |
| Lance | **28.0** | not supported | not supported (needs lance-spark) |
| ORC | 183.9 (via pyarrow) | **24.2** | 144.1 |
| Avro | 1,052.9 | 4,000.9 | **651.9** |
| *Postgres* | *143.4* | | |

- DuckDB is fastest on the formats it reads natively. ClickHouse wins on ORC, where DuckDB goes through pyarrow (8×
  faster on the same files), and Spark wins on Avro. The format alone doesn't decide speed: each engine's reader does.
- Spark pays ~100 ms per query (planning, job start-up, a network round trip to the container) even on tiny queries.
  It's built for big data on many machines, not millisecond queries on a laptop.
- Pairs an engine can't read are shown as not supported, with the reason, rather than left out.
- Postgres still wins the point lookup with its index: 0.4 ms vs 8.5 ms (ClickHouse) and ~150 ms (Spark).
- Spark's `AVG` of a `DECIMAL(15,2)` returns 6 decimal places where Postgres returns 16, so computed decimals with
  4+ decimal places are compared at the shorter precision. Stored decimals and integers are always compared exactly.

### Spark (Docker)

```bash
docker compose up -d spark      # from the repository root; the first start downloads the Iceberg/Delta/Avro jars
```

pg2lake finds it at `sc://localhost:15002` (override with `PG2LAKE_SPARK_URL`) and adds it as an engine; without it,
Spark is simply not offered. The container mounts `out/` and `warehouse/` read-only at the same absolute paths,
because Iceberg metadata stores absolute file paths. Only data in this repository's `out/` is visible to Spark.

## The doctor

`pg2lake doctor` reads only Iceberg metadata (manifests, snapshots, per-file min/max) and scores six things. The weights add up to 100:

| Check | Weight | What it measures |
|---|---|---|
| Small files | 30 | Files under 16 MB that compaction could merge, per partition |
| Delete files | 20 | Delete files and deleted rows every reader has to merge |
| Sort quality | 20 | Min/max overlap between files on the sort key: how many files a point lookup reads |
| Partitioning | 15 | Partitions too small to ever hold a healthy file (suggests a coarser transform), and skew |
| Snapshots | 10 | Snapshots past retention (default 5 days) that expiry would remove |
| Manifests | 5 | Many small manifests that slow down planning |

The sort key is `--sort-key`, else the table's Iceberg sort order, else its partition column. If none is known, that check is shown but not scored.

```
lineitem: 90/100   6,001,215 rows, 84 files, 135.7 MB, partitioning month(l_shipdate), sort order none
  ✗ Partitioning  -10.5/15  84 partitions of month(l_shipdate), median 1.7 MB, 100% under 16.0 MB
  recommendations:
    1. Over-partitioned: most partitions are under 16.0 MB. Use a coarser transform: month(l_shipdate) → year.
```

## The comparison interface

- **Query:** run the same SQL on Postgres and on every engine (DuckDB, ClickHouse via chDB, Spark in Docker) × converted copy
  (Iceberg, Delta, Parquet, ORC, Avro, Vortex, Lance, Arrow IPC). Pick engines and formats; pairs an engine can't
  read are listed as not supported. Each target runs once as a separate first run, then N timed runs (sidebar) give median, min and p95.
  Every result is compared with Postgres. A table and a chart (median bar, one dot per run, log scale) show the
  timings, and you can view any target's result rows.
- **Formats:** convert Postgres tables into any formats from the UI. For one table, see each format's rows, data
  files, size, metadata files and size, write time and size compared with Postgres, with charts. A button checks
  every copy against Postgres.
- The **Formats** tab also has a **Table formats** section: Iceberg, Delta and Lance state for the table
  (ok / not registered / stale / broken), data and metadata files, versions, register time, and
  Register / Re-register buttons.
- **Iceberg layout:** how each Iceberg table is split into files.

Only single `SELECT` / `WITH` statements are accepted, and the Postgres session is read-only.

## Configuration

Environment variables (defaults in brackets):

| Variable | |
|---|---|
| `PG2LAKE_PG_DSN` | Postgres connection string [`host=localhost port=5432 user=postgres password=pg dbname=postgres`] |
| `PG2LAKE_PG_SCHEMA` | Postgres schema [`public`] |
| `PG2LAKE_HOME` | project folder that `out/` and `warehouse/` default to [the current directory] |
| `PG2LAKE_OUT` | where converted copies are written, one folder per format [`./out`] |
| `PG2LAKE_WAREHOUSE` | Iceberg warehouse, Iceberg SQLite catalog and the pg2lake catalog [`./warehouse`] |
| `PG2LAKE_NAMESPACE` | Iceberg namespace [same as the Postgres schema] |
| `PG2LAKE_SPARK_URL` | Spark Connect server [`sc://localhost:15002`] |

## Documentation

- [docs/architecture.md](docs/architecture.md): modules, data flow, files on disk, the pg2lake catalog, engine × target keys
- [docs/formats.md](docs/formats.md): how each file format is written, type changes, Iceberg/Delta registration and the ok / stale / broken states
- [docs/engines.md](docs/engines.md): DuckDB, ClickHouse (chDB) and Spark: what each reads, how, the quirks handled, adding an engine
- [docs/verification.md](docs/verification.md): how copies and results are proven identical, the timing method, the tests

## First results (TPC-H scale factor 0.1)

From a test run on a small Linux VM (2 cores), Postgres 16 with default settings, 3 runs each, median shown:

| | Postgres | Lakehouse |
|---|---|---|
| Size of `lineitem` (600k rows) | 86.6 MB | 13.8 MB (6.3× smaller) |
| Revenue by ship mode | 108 ms | 25 ms |
| TPC-H Q1 | 262 ms | 39 ms |
| Top 10 customers (join) | 107 ms | 12 ms |
| Point lookup by `l_orderkey` (indexed) | 0.2 ms | 18 ms |

The point lookup is the honest counterpoint: Postgres is built for it. Partitioning 600k rows by month also produced 84 files of under 1 MB each, which is exactly the small-files problem the doctor (next) will detect. For this table size, `--transform year` is the better choice.

## Project layout

```
src/pg2lake/
  cli.py        command-line interface
  export.py     Postgres → any format (DuckDB postgres extension), recorded in the catalog
  lakehouse.py  Iceberg catalog, register (PyIceberg add_files), DuckDB views over Iceberg
  compare.py    run SQL on Postgres / DuckDB, compare results, verify queries
  engines.py    query engines: DuckDB, ClickHouse (chDB), Spark (Spark Connect), one view per target and table
  formats.py    writers per file format, how DuckDB reads each one, data vs metadata sizes
  catalog.py    the pg2lake catalog (SQLite): every conversion and what it cost
  runner.py     one query on Postgres + every engine × target: warm-up, N runs, median/min/p95, match
  tableformats.py register the Parquet copy as Iceberg / Delta, and check registered tables are intact
  doctor.py     table health checks and score (Iceberg metadata only)
  pg.py         Postgres helpers (psycopg)
  presets.py    example queries
  app.py        Streamlit interface
docs/           architecture, formats, engines, verification
docker-compose.yml  Spark Connect server (optional engine)
tests/          pytest (`uv run pytest`)
sql/            setup scripts (sample data, Postgres indexes)
```

## Roadmap

- [x] Export with target file size, partitioning, sorting
- [x] Register into Iceberg without copying data
- [x] Verify the copy against Postgres
- [x] Comparison interface
- [x] **Doctor:** table health score (small files, snapshots, delete files, partition skew, sort quality) with recommended fixes
- [ ] Doctor `--apply` (compact, expire snapshots) and a Doctor tab in the UI
- [ ] Naive vs smart export benchmark
- [ ] Incremental sync with an `updated_at` watermark
- [ ] Type-mapping report (`numeric`, `jsonb`, arrays, `timestamptz`)
- [ ] MinIO / S3 storage, scale factor 10 benchmarks
