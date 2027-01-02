title: Web UI
summary: A local Streamlit app over the same functions as the CLI.

```bash
pg2lake ui
```

![Tables page: one query run on Postgres and on a Parquet copy, with the same result and the time each took.](../assets/screens/tables.webp)

| Page | Equivalent |
|---|---|
| Connections | `--url`, `--kind`, `--schema`. Saved without passwords |
| Tables | `tables`, `catalog`; columns, rows, one query on the source and copies compared, download per copy |
| Replication | `cdc list`, `check`, `init`, `run`, `set`, `drop` |
| History | `cdc changes`, as a timeline by time frame, type of change, table and row |
| Snapshots | `cdc snapshot`, `history`; browse the data at each version |
| Changes | `cdc changes`, with charts, filters and the decoded WAL message |
| Convert | `convert`, `register` |
| Verify | `verify`, `checks`; each copy's last result and every earlier check |
| Storage | `storage` |
| Table maintenance | `maintenance`, `--dry-run`, `--apply` |
| Query, Benchmark | `query`, `bench` |

Partitioning can't be set in the UI. Use `convert --partition-by`.

![Table maintenance page: the orders table scores 60 out of 100, with 36 data files and two findings.](../assets/screens/maintenance.webp)

## Security

There is no authentication. Queries run on DuckDB copies can also read any file the process can, for example with `read_text('/etc/hosts')`. Bind it to localhost only, and use an SSH tunnel for remote access:

```bash
pg2lake ui --server.address localhost
```
