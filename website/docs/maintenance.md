title: Table maintenance
summary: Score an Iceberg table's physical layout from metadata alone, then compact, repartition and expire.

```bash
pg2lake maintenance orders                # score and recommendations
pg2lake maintenance orders --dry-run      # the plan
pg2lake maintenance orders --apply        # run it
pg2lake maintenance --json                # all tables, for monitoring
```

## Checks

Scoring reads manifests, snapshots and per-file statistics, never the data files.

| Check | Weight | Loses points for |
|---|---|---|
| Small files | 30 | Files beyond what the data needs, including those that exist only because partitions are tiny |
| Delete files | 20 | Deletes that readers have to merge |
| Sort quality | 20 | Overlapping min/max ranges on the sort key |
| Partitioning | 15 | Partitions under 16 MB, or heavy skew |
| Snapshots | 10 | Snapshots past the retention period |
| Manifests | 5 | Many small manifests |

The sort key is `--sort-key`, else the table's sort order, else its partition column. Without any of these, the check is shown but not scored.

## Example

```text
orders: 60/100   3,000,000 rows, 36 files, 27.9 MB, partitioning month(ordered_on), sort order none
  ✗ Small files   -30.0/30  36 files, median 0.8 MB, 100% under 16.0 MB; 35 more than the data needs
  ✗ Partitioning  -10.5/15  36 partitions of month(ordered_on), median 0.8 MB, 100% under 16.0 MB
  applying:
    - Rewrite data: files near 256.0 MB, partitioning month(ordered_on) → none, sorted by ordered_on
  result (1.4s):
    score                         60/100  →  100/100
    data files                        36  →  1
    data size                    27.9 MB  →  34.0 MB
    full scan                    34.2 ms  →  38.1 ms
    ✓ rewrite: data identical before and after (fingerprint)
```

In the web UI, the Table maintenance page also names the small files that the plan would merge.

## What `--apply` does

1. **Rewrites** the current snapshot with deletes applied, sorted, near the target file size. The new partition spec, sort order and data go into one Iceberg transaction.
2. **Expires** snapshots older than `--retention` (default `5d`). Tagged snapshots are kept.
3. **Removes orphans**, only inside the table's own `data/` and `metadata/` folders.

The table is fingerprinted before and after the rewrite. On a mismatch, the catalog is pointed back at the previous `metadata.json` and the new files are deleted. Expired snapshots can't be recovered.

The shared Parquet copy is never modified, so Delta tables and plain Parquet readers see no change.

## Does it make queries faster?

**Not on local disk.** On SF1 `lineitem`, going from 84 files to 7 left scan times about the same or slightly worse, and size grew 17%, because pyarrow compresses less well than DuckDB's `COPY`:

| Query (DuckDB) | Before | After |
|---|---|---|
| TPC-H Q1, full scan | 25.2 ms | 30.2 ms |
| TPC-H Q6, one year | 5.0 ms | 7.1 ms |
| Lookup by `l_orderkey` | 6.4 ms | 11.9 ms |

On S3 it did help. With the same rows there, read over a connection of about 4 MB/s, three analytics queries got 2.7 to 4.8 times faster after a repair, and one lookup by a column the table isn't sorted by got 2.3 times slower.

## Limits

- Iceberg tables in pg2lake's own catalog only. It can't be pointed at an external catalog, and it doesn't check Delta.
- A rewrite loads the whole table into memory.
- `register` keeps a repaired table that is up to date. `register --replace` returns it to the Parquet copy's files.
- The next `convert` to Parquet [keeps the repaired layout](copy-tables.html), but makes a new Iceberg table, without the older versions.
