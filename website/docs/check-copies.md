title: Verification
summary: How verify decides that a copy is identical, and what it can't prove.

```bash
pg2lake verify orders                                # every copy, every available engine
pg2lake verify orders --formats iceberg --engines duckdb
```

Exits 1 on any difference, so it can gate a pipeline.

## Two independent checks

Both must pass.

| Check | Compares | Computed by |
|---|---|---|
| Rows | A 64-bit hash of each whole row, summed over the table | DuckDB, reading the source and the copy |
| Aggregates | Per column: sum, min, max, text length, true count, non-null count | Postgres itself, against each engine reading the copy |

The row check catches missing, extra, duplicated and changed rows, including values swapped between rows, which leave every aggregate unchanged. The sum is order-independent, so nothing is sorted and memory stays flat.

The aggregates exist because DuckDB also wrote the copy. A DuckDB read error would affect both sides of the row check, but not Postgres's own totals.

Integers and decimals are compared exactly. An early version used a float tolerance, and it hid a +1 error in a sum of 22 billion.

## Failure output

```text
✗ orders [Parquet]: 3,000,000 rows in the source, 3,000,000 in the copy: 2 source rows are not in
the copy, 2 copy rows are not in the source. First in the source: (41, 15265, 237, returned, 5,
92.51, 2023-01-01). First in the copy: (41, 15265, 237, returned, 5, 268.11, 2023-01-01).
```

The example rows are real data. Keep that in mind when you ship the output to a log collector.

## Cost

On SF1 `lineitem` (6 million rows, 13 engine × copy pairs), `verify` takes 17.4 s, against 13.1 s with aggregates only. The source is scanned once per table for the row hash.

## Limits

- `verify` compares with the live table. Writes since the export show up as differences.
- Rows are compared after [type mapping](copy-tables.html#type-mapping), so digits lost from an unconstrained `numeric` aren't reported.
- For ClickHouse and Spark, the row hash proves the files, and only the aggregates prove how those engines read them.
- For MySQL, DuckDB computes the aggregates on both sides, so there is no independent check.
