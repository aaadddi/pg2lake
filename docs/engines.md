# Query engines

Every converted copy can be queried by up to three engines. Postgres runs the same query as the
reference. A pair an engine can't read is shown as **not supported, with the reason**, rather
than left out.

| | Parquet | ORC | Avro | Vortex | Lance | Arrow IPC | Iceberg | Delta |
|---|---|---|---|---|---|---|---|---|
| **DuckDB** (embedded) | ✓ | ✓ via pyarrow | ✓ | ✓ | ✓ | ✓ via pyarrow | ✓ | ✓ |
| **ClickHouse** (chDB, embedded) | ✓ | ✓ | ✓ | ✗ no reader | ✗ no reader | ✓ | ✓ | ✗ not in chDB |
| **Spark 4.1** (Docker) | ✓ | ✓ | ✓ | ✗ no reader | ✗ needs lance-spark | ✗ no reader | ✓ | ✓ |

Spark can't read an ORC copy with a `timestamptz` column (its ORC reader has no such type); that copy is left out
with the reason, and the others still work.

"via pyarrow" means DuckDB has no reader for the format, so the files are scanned by
`pyarrow.dataset` and handed to DuckDB. The timing includes that, and the UI labels it.

## The engine interface

`engines.Engine` is the base class. Each engine, when it is created:

- works out which copies exist (from the pg2lake catalog and the Iceberg catalog) and fills
  `targets = {target: [tables]}`;
- fills `unsupported = {target: reason}` for formats it can't read;
- fills `problems = {"<target>.<table>": reason}` for copies it left out because
  `tableformats.status` says they are `broken` or `stale`;
- sets things up so that plain table names resolve to one target's copy.

Its `run(sql, target, runs, warmup)` method returns a `compare.RunResult`. It never raises for a
bad query: the error is stored in the result. Engines are not thread-safe, so `run` holds the
engine's lock.

`engines.available()` lists the engines that can run right now. `open_engines()` opens them.

## DuckDB

`lakehouse.connect_all` builds one in-memory connection with a schema per target:
`parquet.lineitem` is `read_parquet([...])` over an explicit file list, `iceberg.lineitem` is
`iceberg_scan(metadata.json)`, `delta.lineitem` is `delta_scan(...)`, and so on.
`SET search_path = '<target>'` picks the target.

DuckDB also looks in `main`, whatever the search path, so no table's view may live there: a query on a format the table was
never copied to would read that other copy. `runner.missing_copies` finds such pairs before running, on every engine, and
lists them as "no copy" (`tests/test_missing_copies.py`).

- The Parquet file list is explicit because a Delta registration adds `_delta_log/` inside the
  Parquet folder, and Delta checkpoints are `.parquet` files too.
- ORC and Arrow IPC are pyarrow datasets registered on the connection. They are invisible from
  `con.cursor()`, so queries run on the connection itself.
- DuckDB 2.0: an unfinished result blocks the next statement on that connection, so a result
  over `MAX_ROWS` is aborted explicitly.

## ClickHouse (chDB)

ClickHouse runs embedded in the Python process through [chDB](https://github.com/chdb-io/chdb), with
no server. Each target is a database holding one view per table:

```sql
CREATE VIEW parquet.lineitem AS
  SELECT * FROM file('/…/out/parquet/lineitem/__pg2lake_part=*/*.parquet', Parquet)
  SETTINGS use_hive_partitioning = 0;
CREATE VIEW iceberg.lineitem AS
  SELECT * FROM icebergLocal('/…/warehouse/public/lineitem') SETTINGS iceberg_snapshot_id = <current>;
```

Each query runs after `USE <target>`, wrapped in `SELECT * FROM (…) LIMIT MAX_ROWS + 1`. The result
comes back as an Arrow stream (`ArrowStream`; chDB's `Arrow` output is the IPC *file* format).

chDB quirks the code works around:

- **One server per process.** chDB's embedded server is bound to the folder of the first session,
  so every `ClickHouseEngine` shares one session and recreates its databases.
- **Current-directory check.** `icebergLocal` only reads paths inside the process's *current*
  directory, and `user_files_path` is ignored. Each chDB call runs inside `_fs_root()`, which
  changes the directory to `/` and back, under the engine lock. `config._START_DIR` keeps settings from
  following that change.
- **Hive folders become a column.** `file()` adds `__pg2lake_part` unless `use_hive_partitioning = 0`.
  The glob only matches pg2lake's own layout, which also skips `_delta_log/`.
- **Iceberg version picking.** ClickHouse chooses the metadata.json with the highest version
  number, so views pin the current snapshot id. A mismatch then fails loudly instead of quietly
  reading another table version.

## Spark (Docker)

Spark 4.1 runs as a Spark Connect server in Docker, so the host needs no Java:

```bash
docker compose up -d spark      # from the repository root
docker compose logs -f spark    # wait for "Spark Connect server started"
docker compose stop spark
```

On first start it downloads the Iceberg (`iceberg-spark-runtime-4.1`), Delta (`delta-spark_4.1`)
and Avro jars from Maven Central into the `pg2lake-spark-ivy` volume. pg2lake connects with the
pure-Python `pyspark-client` at `sc://localhost:15002`, or `spark_url` in `pg2lake.toml`. Spark is offered
as an engine only when that port answers.

The container mounts `out/`, `warehouse/` and `pg2lake-data/` **read-only at the same absolute paths as on the
host**, because Iceberg metadata stores absolute `file://` paths. Spark can therefore only see
copies inside these folders of this repository. For the same reason, `tests/test_spark.py` writes its
fixtures to `out/pg2lake-test-<pid>/` and deletes them afterwards.

How targets are read:

| Target | Spark reader |
|---|---|
| parquet | `spark.read.parquet(folder)`, with the partition column dropped |
| orc | `spark.read.orc(folder)` |
| avro | `spark.read.format("avro").load(folder)` |
| iceberg | `spark.read.format("iceberg").load(<metadata.json>)` |
| delta | `spark.read.format("delta").load(folder)`, with the partition column dropped |

Spark's catalog has no per-target databases for path-based tables, so plain table names are
**temp views** that `_use(target)` re-points whenever the target changes. This happens outside
the timed runs. Temp views of tables the target lacks are dropped, so a query can never read
another target's copy.

Session settings that make Postgres SQL work unchanged:

- `spark.sql.ansi.doubleQuotedIdentifiers = true`, so `"column"` is an identifier, as in Postgres.
- `spark.sql.session.timeZone = UTC` (in `docker-compose.yml`).
- Subqueries need an alias, so the row cap is `SELECT * FROM (…) AS pg2lake_q LIMIT …`.

Spark adds about 100 ms to every query: planning, job start-up, and the gRPC round trip to the
container. It's built for large data on many machines, so millisecond queries on a laptop are its
worst case. [benchmarks.md](benchmarks.md) says so next to the numbers.

## Adding an engine

1. Subclass `Engine` in `query/engines.py`. In `__init__`, read `catalog.current(...)` and
   `tableformats.status(...)` to find the copies, and fill `targets`, `unsupported` and `problems`.
2. Implement `run()`. Time each run with `time.perf_counter()` around execute + fetch, keep the
   warm-up separate in `cold`, cap rows at `MAX_ROWS + 1`, and catch every exception into
   `RunResult.error`.
3. Add it to `ENGINES`, `ENGINE_LABELS`, `available()` (only if it can run now), and
   `runner.read_via`.
4. Add a test module with the shared fixture from `tests/lake_fixture.py`, skipped when the
   engine isn't available.
