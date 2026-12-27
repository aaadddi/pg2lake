title: Verification
summary: How verify decides that a copy is identical, and what it can't prove.

```bash
pg2lake verify orders                                # every copy, every available engine
pg2lake verify orders --formats iceberg --engines duckdb
pg2lake verify orders --replication backup           # the copy of one replication
```

The output names the source and the folder of each copy. Only the copies you choose are read. The Verify page has the same choice, and leaves copies in S3 out until you add them.

Exits 1 on any difference, so it can gate a pipeline. If the only problem is that the source changed after the copy was made, it exits 4.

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

## Which side changed?

A copy made by `convert` stops matching when the source changes. `convert` saves a fingerprint of the rows it writes, so `verify` can say which side changed:

- **Outdated:** the copy still holds what was written to it, and the source has changed since. Convert again to update it.
- **Different:** the copy is damaged or was changed.

Copies made by an earlier pg2lake, or with another DuckDB version, have no usable fingerprint. `verify` then says it can't tell. Convert again to get one.

A value misread from the source would be in the fingerprint too. Only a comparison with an unchanged source finds that.

## Replicated tables

A table kept up to date by [replication](keep-up-to-date.html) can be checked while your application writes. `verify` applies the waiting changes, then reads Postgres and the copy at the same position in Postgres's log. Replication continues during the check.

If that position can't be reached within `--timeout` (60 s by default), the result is "waiting" and the exit code is 3. Nothing was compared, so try again. The usual cause is a transaction that has written something and is still open, in any database of the server.

During the check, reads and writes go on. `TRUNCATE` and `ALTER TABLE` on that table wait for it to end, and later statements on the table wait behind them. It also needs one free replication slot for a moment.

## Earlier checks

Every result is saved next to the copies. `pg2lake checks` lists them, and so does the Verify page:

```bash
pg2lake checks orders
```

Saved results leave out the example rows, because those are data from your table. The newest 500 checks of each table are kept.

## Cost

On SF1 `lineitem` (6 million rows, 13 engine × copy pairs), `verify` takes 17.4 s, against 13.1 s with aggregates only. The source is scanned once per table for the row hash.

## Limits

- A copy made by `convert` is compared with the source as it is now. Writes since the export show up as differences.
- Rows are compared after [type mapping](copy-tables.html#type-mapping), so digits lost from an unconstrained `numeric` aren't reported.
- For ClickHouse and Spark, the row hash proves the files, and only the aggregates prove how those engines read them.
- For MySQL, DuckDB computes the aggregates on both sides, so there is no independent check.
