title: Web UI
summary: A local Streamlit app over the same functions as the CLI.

```bash
pg2lake ui
```

![Overview page listing three tables with their number of copies.](../assets/screens/overview.webp)

| Page | Equivalent |
|---|---|
| Connections | `--url`, `--kind`, `--schema`. Saved without passwords |
| Overview, Tables | `tables`, `catalog`; preview, file list and download per copy |
| Replication | `cdc check`, `init`, `run`, `set`, `drop` |
| Snapshots | `cdc snapshot`, `history`; browse the data at each version |
| Changes | `cdc changes`, with charts, filters and the decoded WAL message |
| Convert | `convert`, `register`, `verify` |
| Storage | `storage` |
| Doctor | `doctor`, `--dry-run`, `--apply` |
| Query, Benchmark | `query`, `bench` |

Partitioning can't be set in the UI. Use `convert --partition-by`.

![Doctor page: the orders table scores 60 out of 100, with 36 data files and two findings.](../assets/screens/doctor.webp)

## Security

There is no authentication. Queries run on DuckDB copies can also read any file the process can, for example with `read_text('/etc/hosts')`. Bind it to localhost only, and use an SSH tunnel for remote access:

```bash
pg2lake ui --server.address localhost
```
