# Commands

Every `pg2lake` command. `pg2lake COMMAND --help` lists all its options.

Every command also takes `--kind`, `--url`, `-W`, `--schema` and `--home` (see above). Inside this repository, prefix with `uv run`.

| Command | What it does |
|---|---|
| `pg2lake export TABLE... [--target-file-size 256MB] [--partition-by COL --transform year\|month\|day\|identity] [--sort-by COL1,COL2]` | Postgres → Parquet in `out/parquet/<table>/`, with layout decisions: file size, partitioning, sort order. |
| `pg2lake register TABLE... [--as iceberg,delta\|all]` | The Parquet copy → Iceberg and/or Delta table, reusing its partitioning. Metadata only: the Parquet files are not copied or rewritten, and both table formats share them. |
| `pg2lake convert TABLE... --formats parquet,orc,avro,vortex,lance,arrow\|all [--sort-by COL] [--target-file-size 256MB] [--folder PATH or s3://bucket/folder]` | Postgres → each file format in `out/<format>/<table>/`, or in the folder you choose, recorded in the pg2lake catalog with files, bytes, metadata and write time. (`export` is the same command; partitioning applies to Parquet only.) |
| `pg2lake query "SQL" \| --preset NAME \| --file PATH [--targets parquet,orc,...] [--engines duckdb,clickhouse,spark] [--runs N] [--format table\|markdown\|json\|csv]` | Runs one query on Postgres and on every engine × converted copy: a separate first run, then N timed runs → median, min, p95, and whether each result matches Postgres. Pairs an engine can't read are listed as "not supported", and formats a table was never copied to as "no copy", with the reason. Exits 1 on any mismatch or error, or if a target named with `--targets` has no copy. `--list-presets` shows the example queries. |
| `pg2lake bench [--queries all\|q6,q1,...] [--engines ...] [--targets ...] [--runs 5] [--label TEXT] [--out DIR]` | Every preset query on Postgres and every engine × target, plus storage per format. Saved in the catalog (`--history`, `--export ID`) and written as `report.md`, `queries.csv`, `storage.csv`, `benchmark.json` to `benchmarks/<timestamp>/`. Exits 1 on any mismatch. |
| `pg2lake catalog [TABLE] [--history]` | Every converted dataset: rows, data files and bytes, metadata files and bytes, write time, size vs Postgres. |
| `pg2lake sync TABLE... [--as ...] [layout options]` | Convert to Parquet + `register` + `verify`. |
| `pg2lake checks [TABLE] [--limit 20]` | Earlier results of `verify`, newest first: when, how many copies were identical, and what was wrong. |
| `pg2lake verify [TABLE...] [--formats ... \| --replication NAME] [--engines ...] [--timeout 60s]` | Checks every copy (each file format, Iceberg and Delta) against the source: every row in all columns, and per-column totals as each engine reads them. Names the source, and the folder of each copy. Shows how many rows differ and an example. Says whether the copy or the source changed. Exits non-zero on any difference (4 if only the source changed since). A replicated table is brought up to date first; exit code 3 means that took longer than `--timeout`. |
| `pg2lake storage [TABLE] [--format table\|markdown\|json\|csv]` | Disk use and number of files per format, next to Postgres, per table and in total. |
| `pg2lake tables` | Size in Postgres vs the lakehouse, file count, partitioning. |
| `pg2lake doctor [TABLE...] [--sort-key COL] [--json] [--dry-run \| --apply] [--retention 5d]` | Health score 0–100 for each lakehouse table, from Iceberg metadata only, with recommended fixes. `--dry-run` shows the fix plan; `--apply` runs it (rewrite, expire snapshots, remove orphans) and proves the data is unchanged (see below). |
| `pg2lake cdc list\|check\|init\|run\|status\|snapshot\|history\|changes\|set\|move\|drop [TABLE...]` | Keeps Iceberg copies up to date from Postgres's log: one snapshot, then every insert, update, delete and truncate. `init` creates a publication and a replication slot in Postgres; `drop` removes them. `list` shows every replication, and `--replication NAME` says which one is meant when there are several. `snapshot` takes one now, `history` lists them, `changes` shows each change with old and new values, `set` changes the schedule, `move --folder ...` keeps the tables in another folder from now on. See [cdc.md](cdc.md). |
| `pg2lake ui` | The comparison interface (Streamlit). |
