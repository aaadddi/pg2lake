title: Change data capture
summary: Replicate Postgres changes into Iceberg through a logical slot, with history and point-in-time snapshots.

```bash
pg2lake cdc check orders customers
pg2lake cdc init orders customers --every 60s
pg2lake cdc run
```

`check` only reads. `init` creates the publication and slot, and takes the first snapshot. `run` applies changes on the interval until stopped. Use `run --once` from cron or an orchestrator.

## Requirements

- Postgres 12 or later with `wal_level = logical` (needs a restart) and a free replication slot. Tested on 17, and on [Amazon RDS](amazon-rds.html) with 18.
- A role with `REPLICATION` (`rds_replication` on RDS) that owns the tables and has `CREATE` on the database.
- Ordinary logged tables. Partitioned tables, generated columns and active row-level security are refused.
- Supported column types. `interval`, ranges, composite and geometric types, `money`, domains, and arrays other than integer, text and boolean are refused.

`cdc check` reports each of these per table.

## What it writes to Postgres

One publication and one slot. Tables without a usable primary key also get `REPLICA IDENTITY FULL`, set before the table is published so application updates never fail. In a test with 40,278 updates on `lineitem`, that added 25% more WAL.

`pg2lake cdc drop` removes the publication and slot, and restores the replica identity once no other replication needs it.

> **An idle slot retains WAL until the disk fills.** If you stop running `cdc run`, run `cdc drop`. `cdc status` shows how much WAL the slot is holding. Setting `max_slot_wal_keep_size` in Postgres puts a limit on it; if the slot is invalidated, you need a new snapshot.

## Several replications

A connection can have any number, also of the same table in different places.

```bash
pg2lake cdc init orders --replication backup --folder s3://my-bucket/lake
pg2lake cdc list
pg2lake cdc run --replication backup
```

The first is called `main`. `--replication` is only needed when there are several. Each has its own slot, schedule, snapshots and change log, so one that can't reach S3 doesn't hold up the others. Postgres retains WAL until the slowest has read it.

Copies are named after their replication: `iceberg` for `main`, `iceberg@backup` for `backup`. Use these names with `--formats` in `query` and `verify`.

## Change the destination

```bash
pg2lake cdc move --folder s3://my-bucket/lake --dry-run
pg2lake cdc move --folder s3://my-bucket/lake
```

Moves the tables to another folder or bucket and continues from the same LSN, without a new snapshot. Replication keeps running while files are copied and pauses briefly at the end. File sizes and row counts are checked before the switch, and a failed or cancelled move changes nothing. In the web UI, open the replication and use **Change destination**.

Rows of earlier snapshots don't move. The old files stay unless you add `--delete-old`.

## Consistency

1. The slot is created first and exports a snapshot. The initial copy is read in that snapshot, so there is no gap or overlap with the WAL.
2. Each round peeks at whole committed transactions and folds them to the final state per key.
3. Each table's changes and the LSN are committed in one Iceberg commit.
4. The slot advances only after every table has committed.

| Crash | On the next run |
|---|---|
| During the first snapshot | `init` starts over and removes the old slot and publication |
| Before a table's commit | The changes are read again; unreferenced files are cleaned up later |
| After some tables committed | Changes replay; each table skips those at or below its own LSN |

Tables commit separately. After a crash, two tables can sit at different LSNs until the next run.

Schema changes stop replication with the reason. Recover with `cdc drop`, then `cdc init --replace`.

## Tables without a primary key

These work. Each batch is reduced to how many copies of each distinct row were added or removed, so duplicates and NULLs are handled. If a removed row isn't in the copy, replication stops with an error instead of drifting.

## Change log and snapshots

```bash
pg2lake cdc changes orders --key 42
pg2lake cdc snapshot --name "before import"
pg2lake cdc history
```

Each change is logged with its operation, key, before and after rows, commit time, transaction ID, LSN and the raw `pgoutput` message. Postgres doesn't send old values for keyed tables, so "before" comes from the copy.

![Changes page: 1,200 rows inserted, 451 updated and 81 deleted, with totals per table.](../assets/screens/changes.webp)

Scheduled snapshots are Iceberg versions and expire. Manual ones are protected by an Iceberg tag.

| Data | Default retention | Option |
|---|---|---|
| Scheduled snapshots | 1 hour | `--retention` |
| Manual snapshots | until deleted | |
| Snapshot records and change log | 30 days | `--history` |

```bash
pg2lake cdc set --every 15m --retention 1d --history 90d
```

Rows deleted in Postgres stay in the change log for the `--history` period. Set it to match your data-retention rules. The log isn't signed: anyone with write access to `warehouse/` can alter it.

## S3

```bash
pg2lake cdc init orders customers --folder s3://my-bucket/lake
pg2lake cdc run
```

Same guarantees, with the tables in your bucket. Credentials work [as for copies](copy-tables.html#s3).

- **The catalog and change log stay local**, in `warehouse/`. A commit is a local catalog update after all files are uploaded, so a dropped connection leaves the table unchanged. Back up `warehouse/`: without it, nothing records which metadata file is current.
- **Defaults are 32 MB files and a 5-minute interval.** One changed row downloads and uploads its whole file. From a laptop, one changed row in a 1-million-row table took 25 s (33 MB down, 35 MB up).
- **If S3 is unreachable or the credentials expire**, `run` reports why and retries at the next interval. Postgres retains WAL until a round succeeds.
- **Use a long-lived key or a role** for a service. An `aws login` session ends after some hours.
- Only DuckDB reads these tables from pg2lake. ClickHouse and Spark can't yet.

## Cost

6 million rows, 5 columns, keyed; Postgres 17 in Docker on an Apple silicon laptop, one run each:

| `cdc run --once` after | Time | Peak memory | Files rewritten | Written |
|---|---|---|---|---|
| 1 updated row | 1.0 s | 1.0 GB | 1 | 68 MB |
| 10,000 inserts | 0.7 s | 240 MB | 0 | 29 KB |
| 1,000 scattered updates | 1.4 s | 540 MB | 8 | 144 MB |
| 1,000,000 updates in one transaction | 12.6 s | 2.9 GB | 5 | 72 MB |

- **Copy-on-write.** PyIceberg can't write delete files, so an update rewrites every data file it touches. The file target is 64 MB to limit this; change it with `--target-file-size` at `init`.
- **A transaction is held in memory** until it is applied.
- **Small files accumulate**, one or more per run with changes. Run [`maintenance --apply`](maintenance.html) between rounds.

## Running it as a service

`cdc run` is a foreground process, so any supervisor works. A schedule started from the web UI is a separate process that survives closing the browser, but not a reboot.
