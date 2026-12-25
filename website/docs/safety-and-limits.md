title: Security and limits
summary: What pg2lake can touch, what it stores, and what doesn't work yet.

## Access to your database

- Export, verify and query connections are read-only. Postgres queries have a 120 s timeout; exports don't.
- `cdc init` is the only operation that writes to the source: [a publication, a slot and, for some tables, the replica identity](keep-up-to-date.html#what-it-writes-to-postgres).
- pg2lake never writes passwords to the catalog, the saved connections or the logs, and redacts them from connection errors. The one place a password can be stored is a [settings file](commands.html#settings-file) you fill in yourself, in plain text.

## Data at rest

- Copies are plain files with no access control beyond filesystem permissions. Postgres grants and row-level security don't carry over.
- The CDC change log keeps old values, including those of deleted rows, for 30 days by default.
- `verify` prints an example of differing rows.
- The [web UI](interface.html#security) has no authentication.

## Known limits

| Area | Limit |
|---|---|
| Destinations | Local filesystem, or [S3](copy-tables.html#s3) for converted files except Vortex. No Iceberg, Delta or CDC in S3, no GCS, no external Iceberg catalog |
| Export | Always a full scan. Tables aren't exported in one shared snapshot |
| CDC | Postgres to Iceberg only. Copy-on-write, no partitioned tables, no automatic schema changes |
| MySQL, MariaDB | Export, register, verify and storage only. No CDC, live queries or benchmarks |
| Doctor | Iceberg only. Loads the table into memory to rewrite it |
| Types | Unconstrained `numeric` becomes double. Infinite dates fail in Iceberg and Avro, infinite timestamps in Iceberg and ORC |
| Empty tables | A partitioned export of an empty table writes no files and can't be registered |
| Concurrency | Nothing prevents two exports of the same table at once |
| Spark | Sees only copies inside the repository clone |

Not tested: S3 on AWS itself (only an S3-compatible server), Spark reading CDC tables, CDC on Postgres versions other than 17, and managed Postgres services.

The [project notes](https://github.com/aaadddi/pg2lake/blob/main/docs/PROJECT.md#15-known-issues) track every known issue.

## Project status

Version 0.1, alpha, not on PyPI. Commands and on-disk layout can change. **No licence has been chosen**, so the public source doesn't grant you rights to use or redistribute it. Ask the author first.

Report problems in [GitHub issues](https://github.com/aaadddi/pg2lake/issues). Remove connection strings and row data from the output you paste.
