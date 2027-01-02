# Measured results

Sizes and query times on the TPC-H test data, including where Postgres wins. Run your own with `pg2lake bench`.

Measured in December 2026, when pg2lake still made ORC, Avro, Vortex, Lance and Arrow IPC copies. This version makes Parquet only.

## Size and write time

TPC-H SF 1, sorted by `l_shipdate`, 256 MB target, all copies verified against Postgres:

| lineitem (6M rows) | Parquet | ORC | Vortex | Avro | Arrow IPC | Lance |
|---|---|---|---|---|---|---|
| size | 140.8 MB | 151.4 MB | 160.7 MB | 226.2 MB | 228.9 MB | 268.4 MB |
| vs Postgres | 6.7× smaller | 6.2× | 5.8× | 4.1× | 4.1× | 3.5× |
| write time | 1.9 s | 5.0 s | 7.3 s | 90.2 s | 4.4 s | 4.7 s |

## Query benchmark (TPC-H SF 1, 5 runs after a first run)

`uv run pg2lake bench --label "TPC-H SF1"`: 6 queries × 18 engine × format pairs, **all 108 results identical
to Postgres**. Full report with every table and the raw runs:
[benchmarks/2026-12-15-tpch-sf1/report.md](../benchmarks/2026-12-15-tpch-sf1/report.md)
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
  exactly ([verification.md](verification.md)).

## Disk use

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

## First results (TPC-H scale factor 0.1)

From a test run on a small Linux VM (2 cores), Postgres 16 with default settings, 3 runs each, median shown:

| | Postgres | Lakehouse |
|---|---|---|
| Size of `lineitem` (600k rows) | 86.6 MB | 13.8 MB (6.3× smaller) |
| Revenue by ship mode | 108 ms | 25 ms |
| TPC-H Q1 | 262 ms | 39 ms |
| Top 10 customers (join) | 107 ms | 12 ms |
| Point lookup by `l_orderkey` (indexed) | 0.2 ms | 18 ms |

The point lookup is the honest counterpoint: Postgres is built for it. Partitioning 600k rows by month also produced 84 files of under 1 MB each, which is exactly the small-files problem table maintenance detects. For this table size, `--transform year` is the better choice.
