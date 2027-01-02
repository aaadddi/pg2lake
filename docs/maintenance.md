# Table maintenance

A health score for Iceberg tables, and what `--apply` changes. It was called "the doctor" before: `pg2lake doctor` and
`lake.doctor()` still work until the first release on PyPI, with a note.

`pg2lake maintenance` reads only Iceberg metadata (manifests, snapshots, per-file min/max) and scores six things. The weights add up to 100:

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

`pg2lake maintenance TABLE --dry-run` prints the plan; `--apply` runs it (`maintenance/repair.py`):

1. **Rewrite** (when small files, deletes, sort, partitioning or manifests need it): read the current snapshot with
   deletes applied, sort it, and write it back near the target file size. In the same Iceberg transaction, it sets
   the coarser partition transform (the first one whose partitions reach 16 MB: month → year → none) and the sort order.
2. **Expire** snapshots older than `--retention`, never the current one.
3. **Remove orphans:** files no remaining snapshot uses, **only inside the table's own folder** in the warehouse.

Proof and safety: the table is fingerprinted before and after the rewrite (a hash over every whole row, the row count, and per column the sums,
min/max, text lengths and non-null counts, integers and decimals exact). If anything differs, the catalog is pointed
back at the old metadata.json and the new files are deleted. The rewrite writes new files to
`warehouse/<schema>/<table>/data/`; the Parquet copy in `out/`, which Parquet and Delta also read, is never changed.
Delta is not rewritten: `optimize` would rewrite that shared folder.

### Which files it merges

The Table maintenance page names them under "Files that can be merged" (`maintenance/mergeable.py`): one row per file with its
partition, size, rows, and what it is merged with, oldest partition first. Without dates in the partitions, the order is when each file was added.

- The list follows the plan. Small files in the same partition count, and files of different partitions only if the plan makes
  the partitions coarser. A small file that stays alone in its partition isn't listed.
- Files that were written with an older partitioning may not say which new partition their rows go to. They aren't listed;
  the page says how many there are.
- Its number can be higher than in the "Small files" check, which counts only the files that are too many: 36 files that
  become one are 35 too many.
- `--apply` rewrites the whole table, not only these files.

### What happens to a repair later

- **Converting to Parquet again** writes the new copy in the repaired layout: partitions, sort order and file size. Delta shares
  those files, so it gets that layout too. Iceberg is then registered over them and no longer needs files of its own.
  `--partition-by` or `--sort-by` replaces the repaired layout, and the command says so. `--target-file-size` changes only the size.
  If the source no longer has the columns for it, the default layout is used instead, and the command says why. A copy that goes
  to S3 isn't registered: Iceberg and Delta can't be made from one there yet.
- **Registering again** keeps a repaired table that is up to date. `pg2lake register TABLE --replace` goes back to the Parquet
  copy and deletes the rewritten files.
- **Older versions of the table end** when it is replaced, by a conversion or by `--replace`: that makes a new Iceberg table.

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

**On S3 it did help.** The same rows in Amazon S3, read by DuckDB on a laptop over a connection of about 4 MB/s (2027-01-02,
medians of 5 runs, a new connection each time):

| Query | 85 monthly files → 8 | 500 files from 500 commits → 4 |
|---|---|---|
| TPC-H Q1 (full scan) | 37.0 → 11.2 s, 141 → 41 MB read | 56.3 → 14.1 s, 206 → 52 MB read |
| TPC-H Q6 (one year) | 6.1 → 2.3 s, 22 → 6 MB | 56.3 → 13.0 s, 206 → 48 MB |
| Monthly revenue | 37.5 → 9.5 s, 142 → 34 MB | 56.6 → 11.8 s, 206 → 43 MB |
| Point lookup (`l_orderkey`) | **7.9 → 18.4 s**, 29 → 69 MB | 4.0 → 0.8 s, 3.2 → 1.5 MB |

Nearly all of that time is downloading, so a machine inside AWS should gain less. The point lookup got slower for the reason
given below. The 500 commits only added rows; updates and deletes weren't tried.

84 files of 1.7 MB cost almost nothing to open from a local disk. The file-count penalty shows up where each file is
a separate request (S3/GCS, ~10–100 ms of latency per GET) and where a table has thousands of partitions, not 84.
Two costs are real. First, the files are 17% larger, because PyIceberg's pyarrow writer compresses worse than DuckDB's
`COPY`. Second, the point lookup slows down, because the rewrite clusters by `l_shipdate` while the lookup filters on
`l_orderkey`. With `--sort-key l_orderkey`, the rewrite sorts by that column instead, within each partition
(before 2027-01-02 a partitioned table was still sorted by its partition column first). Changing the Parquet row-group
size (65k–262k rows) moved these numbers by only a few ms either way.
