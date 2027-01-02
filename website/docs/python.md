title: Python API
summary: The Lake object, its methods and return values.

```python
import pg2lake

with pg2lake.connect("postgresql://me@db.example.com:5432/shop", password="...") as lake:
    lake.convert("orders", formats="parquet", partition_by="ordered_on", transform="year")
    lake.register("orders", table_formats="iceberg")
    failed = [r for r in lake.verify("orders") if not r["ok"]]
```

`connect(url, *, password, schema, home, kind)` raises if the database can't be reached. Without `url`, it uses `PG2LAKE_PG_DSN` or the [settings file](commands.html#settings-file).

## Lake

| Method | Returns |
|---|---|
| `tables()`, `schemas()` | Names |
| `convert(tables=None, formats="parquet", *, target_file_size, partition_by, transform, sort_by, folder)` | One dict per table × format. `None` means every table |
| `register(tables=None, table_formats="all")` | One dict per registration |
| `checks(table=None, limit=None)` | Earlier results of `verify`, newest first: `table`, `status`, `checked_at`, `seconds`, `position`, `version`, `copies` |
| `verify(tables=None, engines="duckdb", timeout_s=60)` | Dicts with `table`, `target`, `ok`, `status` (`matched`, `outdated`, `different`, `failed` or `waiting`), `detail`, `location` (the copy's folder), and for a replicated table `position` and `version` |
| `query(sql, engines="duckdb", targets=None, runs=3)` | Timings and match per target, with Postgres |
| `sql(sql, target="parquet", engine="duckdb")` | Rows as dicts, up to 10,000 |
| `storage(table=None)` | Bytes and file counts per format |
| `maintenance(table, replication="main")` | Score, checks and recommendations. Read-only |
| `cdc(replication="main")` | One CDC pipeline, below |
| `replications()` | Every replication as a dict: name, tables, destination, status, WAL held |
| `close()` | Releases engines; copies stay on disk |

`verify` checks with DuckDB only by default. The CLI uses every available engine.

`maintenance --apply` has no Python method yet. Use the CLI.

## CDC

```python
cdc = lake.cdc()
problems = [c for c in cdc.check(["orders"]) if not c.ok]
cdc.init(["orders"], every_s=60)
cdc.run_once()
cdc.snapshot("before import")
cdc.status()
cdc.drop()
```

`cdc.start()` blocks and repeats `run_once()` on the interval until `cdc.stop()` is called from another thread. Failures raise `CDCError` with the reason.
