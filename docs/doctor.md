# The doctor

A health score for Iceberg tables, and what `--apply` changes.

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

## Fixing it: `--apply`

`pg2lake doctor TABLE --dry-run` prints the plan; `--apply` runs it (`doctor/maintenance.py`):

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
