# pg2lake scope (draft, 2026-12-14)

> Changed on 2027-01-02: Parquet is the only file format, with Iceberg and Delta on top
> ([issue 114](https://github.com/aaadddi/pg2lake/issues/114)). The text below is the earlier plan, with six file formats.

## What the app is
Take a Postgres table, **convert** it into several storage formats, **register** each result so engines can find it,
then **run the same query everywhere**: check that every format returns the same answer as Postgres, and measure
what each one costs. Costs include files written, metadata produced, write time, and query time as a median of N runs.

Parked for now: object storage. Direction since 2026-12-16: a pip-installable library for anyone's Postgres, then CDC.

## Two layers: file format and table format
The formats in the request are **file formats**: how the bytes of one file are laid out. Iceberg and Delta are
**table formats**: metadata on top of the data files that turns a folder of files into a table with a schema, snapshots
and file-level statistics. "Register" means different things in each layer:

| File format | Layout | Written with | Table formats that can hold it | What "register" means |
|---|---|---|---|---|
| Parquet | columnar | DuckDB `COPY` (done) | Iceberg (done), Delta, DuckLake | Add the files to a table format, no copy |
| ORC | columnar | PyArrow | Iceberg (spec allows ORC; PyIceberg `add_files` support to verify) | Iceberg if PyIceberg allows it, else a plain-files entry |
| Avro | row-based | fastavro / PyArrow (to verify) | Iceberg spec allows Avro data files; no Python writer path | Plain-files entry |
| Vortex | columnar | DuckDB `vortex` extension | none today | Plain-files entry |
| Lance | columnar | `pylance` | Lance is its own table format (versions, manifests) | The Lance dataset itself |
| Arrow IPC / Feather | columnar, in-memory | PyArrow | none (not meant for storage) | Plain-files entry |

Every converted dataset also gets an entry in **one pg2lake catalog** that lists it with its source table, file format,
table format, location and layout options. The UI and the query runner both work from this catalog.

## Engines
All engines are available to the user. Behind one adapter interface (`register(dataset)`, `run(sql) -> result, timing`)
there is one adapter per engine. A format/engine pair that can't work shows **"not supported" with the reason**, which
is itself a finding. Expected support (✓ native, ~ through a workaround, ✗ none; all to be confirmed in phase 1):

| | Parquet | ORC | Avro | Vortex | Lance | Arrow IPC | Iceberg | Delta |
|---|---|---|---|---|---|---|---|---|
| **DuckDB** (embedded) | ✓ | ~ via PyArrow | ✓ | ✓ | ✓ | ~ community ext. | ✓ | ✓ |
| **ClickHouse** (chDB, embedded) | ✓ | ✓ | ✓ | ✗ | ✗ | ✓ | ✓ | ✗ no deltaLake function in chDB 4.5 |
| **Spark** (PySpark, local, needs Java) | ✓ | ✓ | ✓ (spark-avro) | ✗ | ~ lance-spark | ✗ | ✓ (jar) | ✓ (jar) |
| **Postgres** | baseline: the source table, with its indexes |

A "~" path (for example, PyArrow decoding ORC and handing the result to DuckDB) is timed separately and labelled.
Otherwise the comparison would really be measuring PyArrow.

## Metrics (recorded per run, kept in the catalog for history)
**Conversion:** rows, data files written, data bytes, file-size distribution, metadata files and bytes (Iceberg
metadata.json/manifest lists/manifests, `_delta_log`, Lance `_versions`/`_transactions`), write time, register time,
size vs Postgres.

**Query** (per format × engine): first-run time, then **N runs (user picks N) → median, min, p95**, rows returned,
**result match vs Postgres** (exact for integers/decimals, with a row diff on mismatch), plus files scanned where the
engine reports it.

## UI (Streamlit, replaces the current two tabs)
1. **Convert:** pick table(s), file formats, layout (file size, partition, sort). Run, then see the per-format write metrics.
2. **Catalog:** every dataset with its format and registration status. Buttons to register, re-register or drop.
3. **Query:** SQL box, pick formats × engines and N runs. Shows a result-match grid (✓/✗ per cell), timings
   (median/min/p95) and the results.
4. **Compare:** charts across formats: size, file count, metadata overhead, query medians. Exportable as CSV/markdown
   for the README and blog.

The CLI mirrors this: `convert`, `register`, `query --runs N --engines ... --formats ...`, `catalog`.

## Phases (each one ships, is tested and committed)
1. **Format layer + DuckDB:** writers for all six file formats, the pg2lake catalog, metrics capture, verify per format.
   Confirm the support matrix above with a real read of each format.
2. **Query runner:** formats × engines × N runs, median/min/p95, result matching. CLI first, then the Query tab.
3. **Table formats:** Delta (delta-rs, register without copy) next to Iceberg; Lance as its own table format.
   Catalog tab with register buttons.
4. **ClickHouse adapter** (chDB, embedded, no server). ✓ Done: Parquet, ORC, Avro, Arrow IPC, Iceberg;
   Lance/Vortex/Delta reported as not supported.
5. **Spark adapter** ✓ Done: Spark 4.1 in Docker (docker-compose.yml) over Spark Connect, so the host needs no Java.
   Parquet, ORC, Avro, Iceberg, Delta; Arrow IPC, Lance (lance-spark not installed), Vortex not supported.
6. **Compare tab** and benchmark export; TPC-H SF 1 numbers in the README. ✓ Done: `pg2lake bench` and the Compare tab;
   runs saved in the catalog, exported as report.md / queries.csv / storage.csv / benchmark.json.
7. Back to table maintenance: scoring fix, `--apply` compaction (Iceberg, Delta `optimize`) with before/after numbers.
   ✓ Done for Iceberg: `pg2lake maintenance --dry-run/--apply` and the Table maintenance page; data fingerprinted before/after, rolled
   back on any difference. Delta `optimize` left out on purpose: it would rewrite the Parquet folder shared with the
   Parquet and Iceberg targets.
8. **Library for any Postgres.** ✓ Done: `pg2lake.connect(url, password=...)`, `--url` / `-W` on every command, a
   connection form in the UI, extras (`delta`, `lance`, `clickhouse`, `spark`, `ui`), portable types, storage and file
   counts per format. Licence: Apache 2.0. Left: publish to PyPI.
9. **CDC:** inserts, updates and deletes in Postgres become queryable in the copies. Design below, not started.

## CDC design (phase 9, draft)
> Superseded for version 1 by [docs/cdc.md](docs/cdc.md): Iceberg only, changes committed as real snapshots. The shared
> change log below is still the idea for the other formats.

**Source:** Postgres logical replication with the built-in `pgoutput` plugin: one publication, one replication slot.
An `updated_at` watermark would be simpler, but it misses deletes and any update that forgets the column.

**What it asks of the user's database**, checked up front by a `pg2lake cdc check`:
- `wal_level = logical` (needs a restart; a setting on most managed services). The default is `replica`.
- A role with `REPLICATION`, and permission to create the publication. This is pg2lake's first write to Postgres, so it
  must be an explicit command, never a side effect.
- A primary key (or `REPLICA IDENTITY FULL`) on each table, or updates and deletes can't be matched to rows.
- An unread slot keeps WAL on the server until its disk fills. pg2lake must show the lag, and offer to drop the slot.

**Flow:** create the slot → take the first copy from the slot's snapshot, so nothing is missed or applied twice → read
changes in commit order → write them, then confirm the position to Postgres. If it crashes in between, changes come
again, so applying them must be idempotent (latest change per key, by log position).

**Making changes queryable:** the files can't be edited in place, so each table gets one small change log, shared by
all formats: key, operation, log position, new values. Every copy is then read as *base rows whose key isn't in the log
+ the latest logged version of each key that wasn't deleted*. One mechanism covers all targets, and the same SQL keeps
working. A periodic compaction folds the log into a new base. For Iceberg, commit the changes as real snapshots.

**To measure:** delay from commit to queryable, query slow-down as the log grows, and when compaction pays for itself.

**Proof:** random inserts, updates and deletes while CDC runs, then `verify` every copy at one log position.

**Hard parts:** schema changes mid-stream, `TRUNCATE`, large unchanged (TOASTed) values that `pgoutput` leaves out,
and very large transactions.

## Open questions
- **Table formats:** Iceberg + Delta + Lance's own? Add DuckLake (DuckDB's catalog-in-SQL format)? Hudi is left out
  unless needed: it has no Python writer and requires Spark.
- **Spark:** decided 2026-12-15: Docker + Spark Connect.
- **Partitioning/sorting:** apply to every format, or only to those whose readers use it (Parquet/Iceberg/Delta/Lance)?
