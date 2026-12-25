title: Overview
summary: pg2lake copies Postgres tables into open file and table formats, verifies the copies row by row, and keeps Iceberg copies current from the WAL.

## Components

| Command | Job | Mechanism |
|---|---|---|
| `convert` | Export tables to Parquet, ORC, Avro, Vortex, Lance or Arrow IPC | DuckDB's Postgres scanner; streamed in 131,072-row batches |
| `register` | Create Iceberg or Delta tables over the Parquet files | PyIceberg `add_files`, delta-rs `convert_to_deltalake`; metadata only |
| `verify` | Prove copies match the source | 64-bit hash per row, summed; plus aggregates computed by Postgres |
| `cdc` | Apply inserts, updates, deletes and truncates to Iceberg | Logical replication slot, `pgoutput`, copy-on-write commits |
| `doctor` | Score and compact Iceberg tables | Manifest and snapshot metadata; fingerprinted rewrites |
| `query`, `bench` | Compare latency and results across engines | The same SQL on Postgres, DuckDB, ClickHouse (chDB) and Spark |

`sync` is `convert` to Parquet, `register` and `verify` in one command.

## Architecture

```diagram
Postgres / MySQL
   │  DuckDB ATTACH ... (READ_ONLY)
   ▼
SELECT with type casts, partition column, ORDER BY
   │
   ├─ COPY ─────────▶ out/parquet/<table>/ ──▶ Iceberg   warehouse/<schema>/<table>/metadata/
   │                                      └──▶ Delta     out/parquet/<table>/_delta_log/
   └─ Arrow batches ─▶ out/<format>/<table>/   ORC, Avro, Lance, Arrow IPC (Vortex through COPY)
```

Everything runs in one Python process. State lives in two SQLite files under `warehouse/`: `catalog.db` is the Iceberg catalog, and `pg2lake.db` records conversions, registrations, benchmarks and the CDC pipeline.

## Files on disk

Each database gets its own project folder, `pg2lake-data/<host>-<db>-<schema>-<id>/`, unless you set `--home`. A folder is tied to one source, so a second database can't overwrite the first one's copies.

Iceberg metadata and the catalog store absolute paths. Moving the folder breaks them. To relocate copies, convert again with `--folder`.

## Status

Version 0.1, alpha. Tested on Postgres 17, MySQL 8.4 and MariaDB 11. Read [Security and limits](safety-and-limits.html) before pointing it at production.
