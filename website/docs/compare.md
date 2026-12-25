title: Queries and benchmarks
summary: Run the same SQL on Postgres and on every engine × format pair, with results compared.

```bash
pg2lake query "SELECT status, count(*) FROM orders GROUP BY status" --runs 5
pg2lake query --list-presets
pg2lake bench --engines duckdb,clickhouse --runs 5
pg2lake storage --format markdown
```

`bench` runs every preset query. Presets are generated from your schema, or the TPC-H ones if those tables exist. It writes `report.md`, `queries.csv`, `storage.csv` and `benchmark.json`.

## Method

- One separate first run, then N timed runs. The headline is the median, next to min and p95.
- Timings include fetching the result.
- Results are compared with Postgres, ignoring row order. Integers and decimals must match exactly; floats within 1e-9 relative. Results over 10,000 rows are timed but not compared.
- `query` and `bench` exit 1 on a mismatch.
- Only a single `SELECT` or `WITH` is accepted. The Postgres session is read-only with a 120 s timeout.

DuckDB and chDB run in-process. Spark is reached over Spark Connect, so its times include a round trip. DuckDB reads ORC and Arrow IPC through pyarrow, so those times partly measure pyarrow.

## Reference results

TPC-H SF1, median of 5 runs in ms. 10-core arm64 laptop, local SSD, Postgres 17 in Docker, DuckDB 2.0.1, chDB 4.5.1, Spark 4.1.4.

| Query | Postgres | DuckDB, Parquet | DuckDB, Iceberg | DuckDB, Vortex | ClickHouse, Parquet | Spark, Parquet |
|---|---|---|---|---|---|---|
| Top 10 customers (join) | 1,215.3 | 18.6 | 20.0 | **14.5** | 38.7 | 347.9 |
| TPC-H Q1 | 848.9 | 23.1 | 26.1 | **22.5** | 48.9 | 770.8 |
| Monthly revenue trend | 598.5 | 23.5 | 25.9 | **13.9** | 16.5 | 325.6 |
| Revenue by ship mode | 344.0 | 12.9 | 14.5 | **4.6** | 22.0 | 290.4 |
| TPC-H Q6 | 164.0 | 3.9 | 5.2 | **2.0** | 7.9 | 86.3 |
| Lookup by `l_orderkey` | **0.21** | 9.8 | 10.4 | 5.2 | 8.2 | 85.6 |

- On the five scans, DuckDB on Parquet is 25 to 65 times faster than Postgres. With its index, Postgres is about 47 times faster on the lookup.
- Iceberg adds 1 to 3 ms over plain Parquet at this size.
- The reader matters as much as the format. On ORC, ClickHouse is 6 times faster than DuckDB for Q6.
- Spark pays roughly 100 ms per query for planning and the round trip. SF1 is not what it's built for.

This is a small, warm, single-node test with Postgres at default settings. Run `bench` on your own tables before drawing conclusions. [Full report with every pair](https://github.com/aaadddi/pg2lake/blob/main/benchmarks/2026-12-15-tpch-sf1/report.md).

## Enabling Spark

```bash
docker compose up -d spark
```

Run it from a clone of the repository. pg2lake offers Spark when `sc://localhost:15002` answers, or the address in `PG2LAKE_SPARK_URL`. The container mounts the clone's `out/`, `warehouse/` and `pg2lake-data/` read-only at the same absolute paths, so it can't see copies elsewhere.
