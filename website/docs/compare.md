title: Compare speed and size
summary: Run the same question on Postgres and on every copy, and see what is faster and smaller for your data.

Speed depends on your tables and your questions. pg2lake lets you measure instead of guess. These comparisons need a Postgres database.

## Compare one question

```bash
pg2lake query "SELECT status, count(*) FROM orders GROUP BY status"
```

pg2lake runs it on Postgres and on every copy. For each one you see the time, and whether the answer was the same as Postgres's. In the interface, use the **Query** page.

Each question runs once to warm up, then three more times. The result is the middle value, because a single run can be misleading. Use `--runs 10` for more.

Only questions that read data are accepted, so a mistake can't change your database.

No question in mind? Ask for examples made from your own tables:

```bash
pg2lake query --list-presets
```

## Compare everything

```bash
pg2lake bench
```

This runs all the example questions on every copy, and saves a report with tables you can share. It can take several minutes. In the interface, use the **Benchmark** page.

## Compare sizes

```bash
pg2lake storage
```

![The Storage page: Postgres uses 299 MB, and the copies between 23 and 65 MB, with a chart of sizes and number of files.](../assets/screens/storage.webp)

Iceberg and Delta use the same files as the Parquet copy. Having all three takes hardly more space than having one.

## Query engines

An engine is the program that reads the files. pg2lake includes two, and can use a third:

| Engine | Setup | Reads |
|---|---|---|
| DuckDB | None | Every format |
| ClickHouse | None, included in `[all]` | Parquet, ORC, Avro, Arrow IPC, Iceberg |
| Spark | Runs in Docker | Parquet, ORC, Avro, Iceberg, Delta |

To add Spark, start it from a copy of the pg2lake project folder:

```bash
docker compose up -d spark
```

Spark can only see copies stored inside that project folder.

## What we measured

Six questions on 6 million order lines, on one laptop. Times are in milliseconds, for DuckDB reading each kind of copy:

| Question | Postgres | Parquet | Iceberg | Vortex |
|---|---|---|---|---|
| Top 10 customers | 1,215.3 | 18.6 | 20.0 | 14.5 |
| Price summary | 848.9 | 23.1 | 26.1 | 22.5 |
| Sales per month | 598.5 | 23.5 | 25.9 | 13.9 |
| Sales by shipping method | 344.0 | 12.9 | 14.5 | 4.6 |
| One year of discounts | 164.0 | 3.9 | 5.2 | 2.0 |
| Find one order | **0.21** | 9.8 | 10.4 | 5.2 |

What this tells you:

- **Reports are much faster on a copy.** Parquet was 25 to 65 times faster than Postgres here.
- **Looking up one record is much faster in Postgres.** It has an index that leads straight to the row.
- **Iceberg costs little extra** compared with plain Parquet.

All 108 combinations of question, format and engine gave the same answer as Postgres. The [full report](https://github.com/aaadddi/pg2lake/blob/main/benchmarks/2026-12-15-tpch-sf1/report.md) has every number and the computer we used.
