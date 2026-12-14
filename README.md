# pg2lake

Move Postgres tables into a healthy [Apache Iceberg](https://iceberg.apache.org/) lakehouse, prove the copy is identical, and compare the two side by side.

```
Postgres ──export──▶ Parquet files ──register──▶ Iceberg table ──▶ DuckDB (or any Iceberg engine)
                     (sized, partitioned,        (metadata only,
                      sorted)                     no data copied)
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
uv run pg2lake sync lineitem --partition-by l_shipdate --transform year --sort-by l_shipdate
uv run pg2lake sync orders customer

# 3. Compare
uv run pg2lake tables
uv run pg2lake ui
```

## Commands

| Command | What it does |
|---|---|
| `pg2lake export TABLE... [--target-file-size 256MB] [--partition-by COL --transform year\|month\|day\|identity] [--sort-by COL1,COL2]` | Postgres → Parquet in `out/<table>/`, with layout decisions: file size, partitioning, sort order. |
| `pg2lake register TABLE... [--partition-by COL --transform ...]` | Parquet → Iceberg table. Metadata only: the Parquet files are not copied or rewritten. |
| `pg2lake sync TABLE... [options]` | `export` + `register` + `verify`. |
| `pg2lake verify [TABLE...]` | Checks the lakehouse copy matches Postgres: row count, and per column the sum (exact for integers and decimals), min/max, total text length and non-null count. Exits non-zero on any difference. |
| `pg2lake tables` | Size in Postgres vs the lakehouse, file count, partitioning. |
| `pg2lake ui` | The comparison interface (Streamlit). |

## The comparison interface

- **Query:** run the same SQL on Postgres and on the lakehouse. Shows median and first-run time, results from both sides, and whether the results are identical. Includes TPC-H examples and a point lookup, where Postgres (with an index) should win.
- **Storage:** Postgres size vs lakehouse size per table, and how each lakehouse table is split into files.

Only single `SELECT` / `WITH` statements are accepted, and the Postgres session is read-only.

## Configuration

Environment variables (defaults in brackets):

| Variable | |
|---|---|
| `PG2LAKE_PG_DSN` | Postgres connection string [`host=localhost port=5432 user=postgres password=pg dbname=postgres`] |
| `PG2LAKE_PG_SCHEMA` | Postgres schema [`public`] |
| `PG2LAKE_OUT` | where Parquet files are written [`./out`] |
| `PG2LAKE_WAREHOUSE` | Iceberg warehouse and SQLite catalog [`./warehouse`] |
| `PG2LAKE_NAMESPACE` | Iceberg namespace [same as the Postgres schema] |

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
  export.py     Postgres → Parquet (DuckDB postgres extension)
  lakehouse.py  Iceberg catalog, register (PyIceberg add_files), DuckDB views over Iceberg
  compare.py    run SQL on both engines, compare results, verify
  pg.py         Postgres helpers (psycopg)
  presets.py    example queries
  app.py        Streamlit interface
sql/            setup scripts (sample data, Postgres indexes)
```

## Roadmap

- [x] Export with target file size, partitioning, sorting
- [x] Register into Iceberg without copying data
- [x] Verify the copy against Postgres
- [x] Comparison interface
- [ ] **Doctor:** table health score (small files, snapshots, delete files, partition skew, sort quality) with recommended fixes
- [ ] Naive vs smart export benchmark
- [ ] Incremental sync with an `updated_at` watermark
- [ ] Type-mapping report (`numeric`, `jsonb`, arrays, `timestamptz`)
- [ ] MinIO / S3 storage, scale factor 10 benchmarks
