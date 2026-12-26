# pg2lake

Move Postgres tables into a healthy [Apache Iceberg](https://iceberg.apache.org/) lakehouse, check the copy against the source, and compare the two side by side.

```
Postgres ──convert──▶ Parquet · ORC · Avro · Vortex · Lance · Arrow IPC     (sized, partitioned, sorted)
                         │
                         └─register──▶ Iceberg · Delta    (metadata only, on the same Parquet files)

same SQL on Postgres + DuckDB · ClickHouse (chDB) · Spark (Docker) → results checked, median/min/p95
```

Postgres stays the system of record for the app. The lakehouse copy is for analytics: it is several times smaller, and scans and aggregations run several times faster, without loading the production database.

## Install

Not on PyPI yet. Install it from a checkout, or from a wheel built with `uv build` (Python 3.12+):

```bash
pip install ".[all]"
```

The base install converts to Parquet, ORC, Avro, Vortex and Arrow IPC, registers Iceberg, and queries with DuckDB.
Extras add the rest: `delta`, `lance`, `clickhouse`, `spark`, `ui`, or `all`.

## Use your own database

Postgres and MySQL both work, local or cloud. From the command line (`-W` asks for the password, so it stays
out of your shell history):

```bash
pg2lake tables  --url "postgresql://me@db.example.com:5432/shop?sslmode=require" -W
pg2lake convert orders --formats all --url "postgresql://me@db.example.com:5432/shop" -W
pg2lake storage orders --url "postgresql://me@db.example.com:5432/shop"
pg2lake ui      # click New connection to start

# MySQL (or MariaDB): --kind picks the source, and the URL names the database
pg2lake tables --kind mysql --url "mysql://me@db.example.com:3306/shop?ssl_mode=required" -W
```

To avoid repeating `--url` and `-W`, put them in a settings file: see [Configuration](#configuration). `PGPASSWORD`
and `~/.pgpass` work as they do for `psql` (Postgres only). `--schema` picks a schema (Postgres) or database
(MySQL) other than `public`, or than the one in a MySQL URL.

For MySQL, `ssl_mode=required` insists on encryption, and `ssl_mode=verify_ca&ssl_ca=/path/to/ca.pem` also checks the
server's certificate. The host name is never checked (DuckDB's MySQL reader can't), so `verify_identity` is refused.
An option pg2lake doesn't know is an error, never ignored.

Live SQL (Query and Benchmark) still only runs against Postgres today; Convert, Register, Verify, Storage
and the pg2lake catalog work the same for either kind.

From Python:

```python
import pandas as pd
import pg2lake

lake = pg2lake.connect("postgresql://me@db.example.com:5432/shop", password="...", schema="public")
lake.tables()
lake.convert("orders", formats="all")
lake.register("orders")                                  # Iceberg + Delta over the Parquet copy
pd.DataFrame(lake.storage("orders"))                     # bytes and files per format, vs Postgres
lake.verify("orders")                                    # is every copy identical, row by row?
lake.query("SELECT count(*) FROM orders")                # same SQL on Postgres and every copy
```

- **Postgres is only read.** Every connection is read-only. A conversion does scan the whole table, so for a busy
  production database, point pg2lake at a replica.
- **Passwords are not stored** or shown: not in the catalog, the logs or the UI, which keeps them in the browser session.
- **Each database has its own folder**, `pg2lake-data/<host>-<db>-<schema>-<id>/`, or the one you pass as `--home`.
  pg2lake refuses to write a second database into a folder that already holds another one's copies.
- **MySQL booleans stay small integers** (`tinyint(1)` can hold more than 0 and 1), `timestamp` values are stored in
  UTC, and zero dates (`0000-00-00`) become NULL.
- **Unsigned integers (MySQL) become the next larger signed type**, because ORC, Avro and Iceberg have no unsigned ones.
- **Types every format can't store become text**, the same way in every copy, and the conversion says so: uuid, enum,
  time and interval become text; arrays become JSON text. A `numeric` with no precision becomes a double (about 15
  digits), which is the one change that can lose digits: declare a precision (`numeric(20, 4)`) to keep it exact.
- **`verify` compares every row, in all columns,** and reports how many differ, with an example row from each side.
  A replicated table can be checked while the application writes: both sides are read at the same moment.

## How much space, how many files?

`pg2lake storage [TABLE]` and the **Storage** tab. TPC-H SF 1 `lineitem`, 6,001,215 rows:

| format | total size | vs Postgres | data files | metadata files |
|---|---:|---:|---:|---:|
| Postgres (table + indexes) | 938.6 MB | | — | — |
| Parquet (by year) | 141.5 MB | 6.6× smaller | 7 | 0 |
| Delta Lake * | 141.5 MB | 6.6× smaller | 7 | 1 |
| Iceberg * | 141.5 MB | 6.6× smaller | 7 | 5 |
| ORC | 151.4 MB | 6.2× smaller | 1 | 0 |
| Vortex | 160.7 MB | 5.8× smaller | 1 | 0 |
| Avro | 226.2 MB | 4.2× smaller | 1 | 0 |
| Arrow IPC / Feather | 228.9 MB | 4.1× smaller | 1 | 0 |
| Lance | 268.4 MB | 3.5× smaller | 1 | 3 |

\* Iceberg and Delta use the Parquet copy's files, so keeping them next to Parquet adds only the metadata. Parquet has
7 files because it is partitioned by year; the others are below the 256 MB target file size (Lance overshot it
slightly), so they need one.

## Try it with sample data

Requirements: [uv](https://docs.astral.sh/uv/), Docker.

```bash
# 1. Postgres with sample data (TPC-H)
docker run -d --name pg -e POSTGRES_PASSWORD=pg -p 5432:5432 postgres:17
PGPASSWORD=pg duckdb < sql/01_load_tpch.sql
docker exec -i pg psql -U postgres < sql/03_postgres_indexes.sql

# 2. Postgres → Parquet → Iceberg, then verify the copy
uv sync
export PG2LAKE_PG_DSN=postgresql://postgres:pg@localhost:5432/postgres     # or: uv run pg2lake config --init
uv run pg2lake sync lineitem --partition-by l_shipdate --transform year --sort-by l_shipdate --as all
uv run pg2lake sync orders customer --as all

# 3. Compare
uv run pg2lake tables
uv run pg2lake ui
```

To fill a database of your choice with all eight TPC-H tables, give `scripts/load_tpch.py` its type and host. It works
with Postgres, MySQL, MariaDB and MongoDB (as a place for test data only: pg2lake can't copy from MongoDB yet).

```bash
export TPCH_PASSWORD=...        # or -W to be asked for it
uv run python scripts/load_tpch.py postgres --host localhost --database postgres --schema tpch
uv run python scripts/load_tpch.py mysql --host db.example.com --user admin --database tpch --scale 1
uv run --extra mongodb python scripts/load_tpch.py mongodb --host localhost --user root --database tpch
```

The default scale, 0.1, is about 870,000 rows. The script stops if one of the tables already exists, unless you add
`--replace`, which **deletes those tables** and loads them again. It ends by comparing the row counts with the generated
data, and exits 1 if they differ. A failed load is rolled back in Postgres; in the others it stays incomplete. The tables
have primary keys (MongoDB: unique indexes) but no foreign keys. `--help` lists the other options.

## Commands

Every command also takes `--kind`, `--url`, `-W`, `--schema` and `--home` (see above). Inside this repository, prefix with `uv run`.

| Command | What it does |
|---|---|
| `pg2lake export TABLE... [--target-file-size 256MB] [--partition-by COL --transform year\|month\|day\|identity] [--sort-by COL1,COL2]` | Postgres → Parquet in `out/parquet/<table>/`, with layout decisions: file size, partitioning, sort order. |
| `pg2lake register TABLE... [--as iceberg,delta\|all]` | The Parquet copy → Iceberg and/or Delta table, reusing its partitioning. Metadata only: the Parquet files are not copied or rewritten, and both table formats share them. |
| `pg2lake convert TABLE... --formats parquet,orc,avro,vortex,lance,arrow\|all [--sort-by COL] [--target-file-size 256MB] [--folder PATH or s3://bucket/folder]` | Postgres → each file format in `out/<format>/<table>/`, or in the folder you choose, recorded in the pg2lake catalog with files, bytes, metadata and write time. (`export` is the same command; partitioning applies to Parquet only.) |
| `pg2lake query "SQL" \| --preset NAME \| --file PATH [--targets parquet,orc,...] [--engines duckdb,clickhouse,spark] [--runs N] [--format table\|markdown\|json\|csv]` | Runs one query on Postgres and on every engine × converted copy: a separate first run, then N timed runs → median, min, p95, and whether each result matches Postgres. Pairs an engine can't read are listed as "not supported", and formats a table was never copied to as "no copy", with the reason. Exits 1 on any mismatch or error, or if a target named with `--targets` has no copy. `--list-presets` shows the example queries. |
| `pg2lake bench [--queries all\|q6,q1,...] [--engines ...] [--targets ...] [--runs 5] [--label TEXT] [--out DIR]` | Every preset query on Postgres and every engine × target, plus storage per format. Saved in the catalog (`--history`, `--export ID`) and written as `report.md`, `queries.csv`, `storage.csv`, `benchmark.json` to `benchmarks/<timestamp>/`. Exits 1 on any mismatch. |
| `pg2lake catalog [TABLE] [--history]` | Every converted dataset: rows, data files and bytes, metadata files and bytes, write time, size vs Postgres. |
| `pg2lake sync TABLE... [--as ...] [layout options]` | Convert to Parquet + `register` + `verify`. |
| `pg2lake checks [TABLE] [--limit 20]` | Earlier results of `verify`, newest first: when, how many copies were identical, and what was wrong. |
| `pg2lake verify [TABLE...] [--formats ...] [--engines ...] [--timeout 60s]` | Checks every copy (each file format, Iceberg and Delta) against the source: every row in all columns, and per-column totals as each engine reads them. Shows how many rows differ and an example. Says whether the copy or the source changed. Exits non-zero on any difference (4 if only the source changed since). A replicated table is brought up to date first; exit code 3 means that took longer than `--timeout`. |
| `pg2lake storage [TABLE] [--format table\|markdown\|json\|csv]` | Disk use and number of files per format, next to Postgres, per table and in total. |
| `pg2lake tables` | Size in Postgres vs the lakehouse, file count, partitioning. |
| `pg2lake doctor [TABLE...] [--sort-key COL] [--json] [--dry-run \| --apply] [--retention 5d]` | Health score 0–100 for each lakehouse table, from Iceberg metadata only, with recommended fixes. `--dry-run` shows the fix plan; `--apply` runs it (rewrite, expire snapshots, remove orphans) and proves the data is unchanged (see below). |
| `pg2lake cdc check\|init\|run\|status\|snapshot\|history\|changes\|set\|drop [TABLE...]` | Keeps Iceberg copies up to date from Postgres's log: one snapshot, then every insert, update, delete and truncate. `init` creates a publication and a replication slot in Postgres; `drop` removes them. `snapshot` takes one now, `history` lists them, `changes` shows each change with old and new values, `set` changes the schedule. See [docs/cdc.md](docs/cdc.md). |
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

### Query benchmark (TPC-H SF 1, 5 runs after a first run)

`uv run pg2lake bench --label "TPC-H SF1"`: 6 queries × 18 engine × format pairs, **all 108 results identical
to Postgres**. Full report with every table and the raw runs:
[benchmarks/2026-12-15-tpch-sf1/report.md](benchmarks/2026-12-15-tpch-sf1/report.md)
(10-core arm64 laptop, Postgres 17, DuckDB 2.0.1, chDB 4.5.1, Spark 4.1.4).

Median ms, best format for each engine:

| query | Postgres | DuckDB | ClickHouse | Spark |
|---|---:|---:|---:|---:|
| Revenue by ship mode | 344.0 | **4.6** (Vortex) | 22.0 (Parquet) | 290.4 (Parquet) |
| TPC-H Q1 | 848.9 | **22.5** (Vortex) | 48.9 (Parquet) | 770.8 (Parquet) |
| TPC-H Q6 | 164.0 | **2.0** (Vortex) | 7.9 (Parquet) | 82.5 (Iceberg) |
| Monthly revenue trend | 598.5 | **13.9** (Vortex) | 16.5 (Parquet) | 325.6 (Parquet) |
| Top 10 customers (join) | 1,215.3 | **14.5** (Vortex) | 35.9 (Arrow IPC) | 347.9 (Parquet) |
| Point lookup (indexed) | **0.21** | 5.2 (Vortex) | 8.2 (Iceberg) | 85.6 (Parquet) |

TPC-H Q6 on every pair:

| format | DuckDB | ClickHouse | Spark |
|---|---:|---:|---:|
| Vortex | **2.0** | not supported | not supported |
| Parquet | 3.9 | 7.9 | 86.3 |
| Delta Lake (Parquet) | 4.7 | not supported | 162.7 |
| Iceberg (Parquet) | 5.2 | 9.6 | 82.5 |
| Arrow IPC / Feather | 25.2 (via pyarrow) | 46.6 | not supported |
| Lance | 30.8 | not supported | not supported |
| ORC | 170.0 (via pyarrow) | **26.6** | 127.3 |
| Avro | 1,083.4 | 4,099.4 | **685.8** |
| *Postgres* | *164.0* | | |

- On the five analytics queries, the fastest copy (DuckDB on Vortex) is 38–84× faster than Postgres, and the Parquet
  copy takes 4–7× less disk than the Postgres table with its indexes.
- The format alone doesn't decide speed: each engine's reader does. ClickHouse wins on ORC, where DuckDB goes
  through pyarrow (6× faster on the same files). Spark wins on Avro. ClickHouse beats DuckDB on the monthly trend's
  Parquet scan and on point lookups over Parquet/Iceberg.
- Iceberg and Delta cost DuckDB little over plain Parquet (5.2 / 4.7 vs 3.9 ms on Q6): reading their metadata
  is cheap at this size.
- Spark pays about 100 ms per query (planning, job start-up, a network round trip to the container) even on tiny
  queries. It's built for big data on many machines, not millisecond queries on a laptop.
- Pairs an engine can't read are shown as not supported, with the reason, rather than left out.
- Postgres wins the point lookup with its index by 25× or more. That's the honest counterexample.
- Spark's `AVG` of a `DECIMAL(15,2)` returns 6 decimal places where Postgres returns 16, so computed decimals
  with 4+ decimal places are compared at the shorter precision. Stored decimals and integers are always compared
  exactly ([docs/verification.md](docs/verification.md)).

### Spark (Docker)

```bash
docker compose up -d spark      # from the repository root; the first start downloads the Iceberg/Delta/Avro jars
```

pg2lake finds it at `sc://localhost:15002` (or at `spark_url` in `pg2lake.toml`) and adds it as an engine; without it,
Spark is simply not offered. The container mounts `out/` and `warehouse/` read-only at the same absolute paths,
because Iceberg metadata stores absolute file paths. `pg2lake-data/` is mounted too; copies elsewhere aren't visible to Spark.

## The doctor

`pg2lake doctor` reads only Iceberg metadata (manifests, snapshots, per-file min/max) and scores six things. The weights add up to 100:

| Check | Weight | What it measures |
|---|---|---|
| Small files | 30 | Files beyond what the data needs: those compaction could merge within a partition, plus those that exist only because partitions are too small |
| Delete files | 20 | Delete files and deleted rows every reader has to merge |
| Sort quality | 20 | Min/max overlap between files on the sort key: how many files a point lookup reads |
| Partitioning | 15 | Partitions too small to ever hold a healthy file (suggests a coarser transform), and skew |
| Snapshots | 10 | Snapshots past retention (default 5 days) that expiry would remove |
| Manifests | 5 | Many small manifests that slow down planning |

The sort key is `--sort-key`, else the table's Iceberg sort order, else its partition column. If none is known, that check is shown but not scored.

```
lineitem: 60/100   6,001,215 rows, 84 files, 135.7 MB, partitioning month(l_shipdate), sort order none
  ✗ Small files   -30.0/30  84 files, median 1.7 MB, 100% under 16.0 MB; 83 more than the data needs (83 only because partitions are too small)
  ✗ Partitioning  -10.5/15  84 partitions of month(l_shipdate), median 1.7 MB, 100% under 16.0 MB, largest/median 1.0×
  recommendations:
    1. Repartition more coarsely: 84 small files hold 135.7 MB, which fits in ~1. Compaction alone can't merge across partitions.
    2. Over-partitioned: most partitions are under 16.0 MB. Use a coarser transform: month(l_shipdate) → year.
```

An earlier version scored this table 90: it counted only files that compaction could merge *within* a partition,
and with one file per month there are none. Files that are small only because their partition is small now count too.

### Fixing it: `--apply`

`pg2lake doctor TABLE --dry-run` prints the plan; `--apply` runs it (`maintenance.py`):

1. **Rewrite** (when small files, deletes, sort, partitioning or manifests need it): read the current snapshot with
   deletes applied, sort it, and write it back near the target file size. In the same Iceberg transaction, it sets
   the coarser partition transform (the first one whose partitions reach 16 MB: month → year → none) and the sort order.
2. **Expire** snapshots older than `--retention`, never the current one.
3. **Remove orphans:** files no remaining snapshot uses, **only inside the table's own folder** in the warehouse.

Proof and safety: the table is fingerprinted before and after the rewrite (a hash over every whole row, the row count, and per column the sums,
min/max, text lengths and non-null counts, integers and decimals exact). If anything differs, the catalog is pointed
back at the old metadata.json and the new files are deleted. The rewrite writes new files to
`warehouse/<schema>/<table>/data/`; the Parquet copy in `out/`, which Parquet and Delta also read, is never changed.
Delta is not rewritten: `optimize` would rewrite that shared folder. Re-registering the table goes back to the Parquet
copy and deletes the rewritten files.

The table above (TPC-H SF 1 lineitem, exported naively with monthly partitions), on an M-series laptop:

```
    score                         60/100  →  100/100
    data files                        84  →  7
    data size                   135.7 MB  →  158.7 MB
    partitioning       month(l_shipdate)  →  year(l_shipdate)
    sort order                      none  →  l_shipdate
    ✓ rewrite: data identical before and after (fingerprint)        (2.3 s in total)
```

The honest part: on a local SSD, query times **did not improve**. Medians of 5 runs before → after:

| Query | DuckDB | ClickHouse |
|---|---|---|
| TPC-H Q1 (full scan) | 25.2 → 30.2 ms | 45.5 → 44.8 ms |
| TPC-H Q6 (one year) | 5.0 → 7.1 ms | 7.7 → 8.2 ms |
| Monthly revenue | 24.9 → 26.6 ms | 17.4 → 17.7 ms |
| Point lookup (`l_orderkey`) | 6.4 → 11.9 ms | 7.6 → 11.8 ms |

84 files of 1.7 MB cost almost nothing to open from a local disk. The file-count penalty shows up where each file is
a separate request (S3/GCS, ~10–100 ms of latency per GET) and where a table has thousands of partitions, not 84.
Two costs are real. First, the files are 17% larger, because PyIceberg's pyarrow writer compresses worse than DuckDB's
`COPY`. Second, the point lookup slows down, because the rewrite clusters by `l_shipdate` while the lookup filters on
`l_orderkey`. With `--sort-key l_orderkey`, the rewrite sorts by that column instead. Changing the Parquet row-group
size (65k–262k rows) moved these numbers by only a few ms either way.

## The comparison interface

- **Connections** (the home page): your connections, whether each can be reached, and **New connection**, which asks for the
  type (Postgres or MySQL) and then the URL, password and schema (or database) in a popup. The list is saved in
  `pg2lake-data/connections.json` without passwords, so you type them again after refreshing the page. **Archive** hides a
  connection until you restore it; its copies stay, and its replication goes on.
- **Open** a connection to get the pages below, starting with an **Overview**. For MySQL,
  the pages that need Postgres say "Coming soon".
- **Tables:** every table with its number of rows and copies ("≈" marks the database's own estimate, used for large tables).
  **Details** opens one: its columns and first rows, which you can hide, and a **query** field. Run the query on the source
  (Postgres or MySQL), on a copy, or on both: then it says whether the results are the same and how long each took. Below
  are the table's copies, each with its folder, files, first rows, and a download in that format. A copy that is out of
  date is explained there, with a button to update it.
- **Replication:** keep Iceberg copies up to date from Postgres's log, on a schedule ([docs/cdc.md](docs/cdc.md)).
- **History:** what changed in the replicated tables, newest first. Choose a time frame, the type of change, a table or one row.
- **Snapshots:** every capture with its time; open one to see the data as it was, or take one now.
- **Changes:** how much changed, over time and per table. Click through to each change: its time, old and new values, and
  Postgres's own log entry.
- **Query:** run the same SQL on Postgres and on every engine (DuckDB, ClickHouse via chDB, Spark in Docker) × converted copy
  (Iceberg, Delta, Parquet, ORC, Avro, Vortex, Lance, Arrow IPC). Pick engines and formats; pairs an engine can't
  read, and formats the table was never copied to, are listed under **Can't run**. Each target runs once as a separate first run, then N timed runs give median, min and p95.
  Every result is compared with Postgres. A table and a chart (median bar, one dot per run, log scale) show the
  timings, and you can view any target's result rows.
- **Storage:** disk use and number of files (data and metadata) per format next to Postgres, for one table or all
  together, as charts and an exact table, with a CSV download.
- **Benchmark:** every example query on every engine × format, or open a saved run. A heatmap shows each pair's median
  against Postgres. Also shown: the fastest pair per query and a format × engine table per query. Downloads:
  `report.md`, `queries.csv`, `storage.csv`, `benchmark.json`.
- **Convert:** convert Postgres tables into any formats from the UI. For one table, see each format's rows, data
  files, size, metadata files and size, write time and size compared with Postgres, with charts.
- **Verify:** whether each table's copies were identical when last checked, a button to check again, what was wrong, and
  every earlier check.
- The **Convert** page also has a **Table formats** section: Iceberg, Delta and Lance state for the table
  (ok / not registered / stale / broken), data and metadata files, versions, register time, and
  Register / Re-register buttons.
- **Doctor:** each Iceberg table's health score, checks and recommendations; the fix plan and an **Apply** button
  (with a confirmation box), before/after table, earlier fixes, and the file-size histogram.

Only single `SELECT` / `WITH` statements are accepted, and they run read-only in Postgres and MySQL.

## Configuration

Settings can live in a file, `pg2lake.toml`, so passwords and addresses stay out of your code and shell history:

```bash
pg2lake config --init     # creates pg2lake.toml in the current folder, readable only by you
pg2lake config            # shows the settings in use, without the password
```

```toml
[source]
kind = "postgres"                                   # or "mysql"
url = "postgresql://me@db.example.com:5432/shop"
password = 'as it is, no percent-encoding'
schema = "public"

[folders]                                           # relative paths start at this file's folder
home = "data"                                       # or out and warehouse separately

[s3]                                                # for copies in S3; leave out to use ~/.aws
access_key_id = "..."
secret_access_key = '...'

[engines]
spark_url = "sc://localhost:15002"
```

Every line is optional. **Keep the file out of Git**: this repository ignores it, and yours should too. The file's password
is only used with the file's own `url`: with another database, its password, schema and folders are left out.

Each setting also has an environment variable, for servers and CI. An option such as `--url` wins over a variable, which
wins over the file.

| Variable | In the file | |
|---|---|---|
| `PG2LAKE_CONFIG` | | the settings file to use [`./pg2lake.toml`] |
| `PG2LAKE_KIND` | `kind` | `postgres` or `mysql` [`postgres`] |
| `PG2LAKE_PG_DSN` | `url` | URL or `host=... dbname=...` string; there is no default |
| `PG2LAKE_PASSWORD` | `password` | the password, if it isn't in the URL; not used with `--url` |
| `PG2LAKE_PG_SCHEMA` | `schema` | schema (Postgres) [`public`] or database (MySQL) [the one in the URL] |
| `PG2LAKE_HOME` | `home` | folder that holds `out/` and `warehouse/` [`pg2lake-data/<database>/`; the current folder for the local sample database] |
| `PG2LAKE_OUT` | `out` | where converted copies are written, one folder per format [`out/` in `home`] |
| `PG2LAKE_WAREHOUSE` | `warehouse` | Iceberg warehouse, Iceberg SQLite catalog and the pg2lake catalog [`warehouse/` in `home`] |
| `PG2LAKE_NAMESPACE` | | Iceberg namespace [same as the schema] |
| `PG2LAKE_SPARK_URL` | `spark_url` | Spark Connect server [`sc://localhost:15002`] |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | the same in `[s3]`, in lower case without `AWS_` | S3 login [what AWS's own tools use: `~/.aws`, or the role of the machine] |
| `AWS_REGION` | `region` | S3 region [the bucket's own] |
| `AWS_ENDPOINT_URL_S3` | `endpoint` | address of an S3 service other than AWS, such as `https://minio.example.com:9000` |

### Copies in S3

```bash
pg2lake convert orders --formats all --folder s3://my-bucket/lake
pg2lake verify orders            # reads every row back from S3
```

The bucket must exist, and the login must be allowed to list, read, write and delete files in that folder. This works for
Parquet, ORC, Avro, Lance and Arrow IPC, read with DuckDB. Vortex and Delta in S3, and reading there with ClickHouse or Spark,
aren't supported yet. It is tested with AWS and with an S3-compatible server.

Iceberg tables in S3 come from replication, which also keeps them up to date ([docs/cdc.md](docs/cdc.md), "In S3"):

```bash
pg2lake cdc init orders --folder s3://my-bucket/lake
pg2lake cdc run                  # every 5 minutes, until stopped
```

The simplest login is AWS's own tool: run `aws login`, and set `AWS_PROFILE` if you gave the profile a name. pg2lake asks the tool
for a new key before the current one ends.

## Documentation

The website, with the user documentation, is in [website/](website/): `uv run --no-project website/build.py` builds it into
`website/_site`, and `.github/workflows/website.yml` publishes it to GitHub Pages from `main`.

- [docs/PROJECT.md](docs/PROJECT.md): **start here**: how everything works, known issues, what is left, what CDC needs
- [docs/architecture.md](docs/architecture.md): modules, data flow, files on disk, the pg2lake catalog, engine × target keys
- [docs/formats.md](docs/formats.md): how each file format is written, type changes, Iceberg/Delta registration and the ok / stale / broken states
- [docs/engines.md](docs/engines.md): DuckDB, ClickHouse (chDB) and Spark: what each reads, how, the quirks handled, adding an engine
- [docs/cdc.md](docs/cdc.md): change data capture: the flow, what Postgres needs, crash safety, costs and limits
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

The point lookup is the honest counterpoint: Postgres is built for it. Partitioning 600k rows by month also produced 84 files of under 1 MB each, which is exactly the small-files problem the doctor detects. For this table size, `--transform year` is the better choice.

## Project layout

```
src/pg2lake/
  cli.py        command-line interface
  api.py        the Python API: pg2lake.connect() and Lake
  storage.py    disk use and number of files per format, next to Postgres
  export.py     Postgres → any format (DuckDB postgres extension), recorded in the catalog
  lakehouse.py  Iceberg catalog, register (PyIceberg add_files), DuckDB views over Iceberg
  compare.py    run SQL on Postgres / DuckDB, compare results, verify queries
  engines.py    query engines: DuckDB, ClickHouse (chDB), Spark (Spark Connect), one view per target and table
  formats.py    writers per file format, how DuckDB reads each one, data vs metadata sizes
  catalog.py    the pg2lake catalog (SQLite): every conversion and what it cost
  rowcheck.py   row-by-row check of a copy against its source
  runner.py     one query on Postgres + every engine × target: warm-up, N runs, median/min/p95, match
  benchmark.py  every preset × engine × target + storage, saved in the catalog, exported as md/csv/json
  tableformats.py register the Parquet copy as Iceberg / Delta, and check registered tables are intact
  doctor.py     table health checks and score (Iceberg metadata only)
  maintenance.py doctor --apply: plan, rewrite / expire / remove orphans, fingerprint proof, rollback
  app_home.py   the interface's home page: connections, and making a new one
  connections.py  the saved list of connections (no passwords)
  copies.py     one table's copies: preview, files, download
  app_*.py      the interface's other pages and helpers
  cdc/          change data capture: Postgres WAL → Iceberg
  sources/      one module per database: postgres.py (psycopg), mysql.py (through DuckDB)
  presets.py    example queries
  app.py        Streamlit interface
docs/           architecture, formats, engines, verification
docker-compose.yml  Spark Connect server (optional engine)
website/        homepage and user guide for GitHub Pages (docs/*.md, put into layout.html by build.py)
tests/          pytest (`uv run pytest`)
sql/            setup scripts (sample data, Postgres indexes)
scripts/        load_tpch.py (test data for any supported database), cdc_sandbox.py (a busy test Postgres)
```

## Licence

[Apache License 2.0](LICENSE). You may use, change and redistribute pg2lake, also commercially, under its terms.

## Roadmap

- [x] Export with target file size, partitioning, sorting
- [x] Register into Iceberg without copying data
- [x] Verify the copy against Postgres
- [x] Comparison interface
- [x] Six file formats (Parquet, ORC, Avro, Vortex, Lance, Arrow IPC), Iceberg and Delta on the same files
- [x] Three engines: DuckDB, ClickHouse (chDB), Spark (Docker), each result checked against Postgres
- [x] Benchmarks: `pg2lake bench` and the Benchmark tab, exported as markdown / CSV / JSON
- [x] **Doctor:** table health score (small files, snapshots, delete files, partition skew, sort quality) with recommended fixes
- [x] Doctor `--apply` (rewrite with coarser partitioning and sort order, expire snapshots, remove orphans, verified identical) and a Doctor tab
- [ ] Naive vs smart export benchmark
- [x] Any Postgres by URL and password, a Python API, a pip-installable package with extras
- [x] Storage and file-count comparison per format (`pg2lake storage`, Storage tab)
- [ ] Publish to PyPI
- [x] CDC from Postgres to Iceberg: interface, command line and Python ([docs/cdc.md](docs/cdc.md))
- [x] CDC to Iceberg tables in S3
- [ ] CDC from MySQL
- [ ] Type-mapping report (`numeric`, `jsonb`, arrays, `timestamptz`)
- [x] Copies in S3 (Parquet, ORC, Avro, Lance, Arrow IPC)
- [ ] Delta tables in S3, Google Cloud Storage, Snowflake
- [ ] Benchmarks on object storage, scale factor 10
