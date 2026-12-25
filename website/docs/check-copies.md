title: Check your copies
summary: pg2lake compares every row with the original, so you don't have to trust the copy blindly.

## Run a check

```bash
pg2lake verify orders
```

Without a table name, it checks every copy you have. In the interface, there is a button for it on the **Convert** page.

A good result looks like this:

```text
✓ orders [Parquet]: 3,000,000 rows identical in all 7 columns; 16 totals match Postgres's own.
```

If something is different, you see how many rows, and an example from each side. The command also ends with an error code, so a script can react to it.

## What is checked?

Two separate checks run, and both must pass.

**Every row.** pg2lake calculates a short fingerprint of each complete row, in the database and in the copy, and compares them. This finds rows that are missing, extra, doubled or changed, in any column.

**The totals.** Postgres adds up its own columns: sums, smallest and largest values, text lengths, and how many values are filled in. The copy must give the same results. This is a second opinion, because Postgres does the counting itself.

Whole numbers and fixed-size decimals must match exactly. No "close enough".

## Why might a check fail?

**Your database changed after the copy.** This is the usual reason. A check compares the copy with the table *as it is now*. If your app added an order a minute ago, the copy doesn't have it. Copy again, or [keep the copy up to date](keep-up-to-date.html).

**The copy was damaged or edited.** Make it again with `convert` or `sync`.

If neither explains it, please [report it](https://github.com/aaadddi/pg2lake/issues). A wrong copy is the most serious kind of bug here.

## What isn't covered?

- Numbers stored in a `numeric` column without a fixed size keep about 15 digits. The check compares them after that change, so it doesn't report the lost digits. See [Values that are stored differently](copy-tables.html#values-that-are-stored-differently).
- For MySQL, there is no second opinion: pg2lake calculates the totals on both sides.
- For ClickHouse and Spark, the rows in the files are proven, and what those engines read is checked by the totals.
