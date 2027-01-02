# pg2lake: the whole project in one place

Written 2026-12-23 against commit `4f8ef66`, and updated the same day when `verify` was fixed, before change data capture (CDC) work starts. It covers what the project
does, how each part works, what has been proven, and what is still broken or missing.

Deeper detail lives in [architecture.md](architecture.md), [formats.md](formats.md), [engines.md](engines.md) and
[verification.md](verification.md). Command options are in [commands.md](commands.md), settings in [configuration.md](configuration.md) and benchmark tables in [benchmarks.md](benchmarks.md).

**Contents:** [1. Purpose](#1-purpose) · [2. Status](#2-status) · [3. End-to-end flow](#3-end-to-end-flow) ·
[4. Sources](#4-sources) · [5. Conversion](#5-conversion) · [6. Table formats](#6-table-formats) ·
[7. Catalog and files on disk](#7-catalog-and-files-on-disk) · [8. Engines](#8-query-engines) ·
[9. Verification](#9-verification) · [10. Doctor](#10-the-doctor) · [11. Storage and benchmarks](#11-storage-and-benchmarks) ·
[12. Interfaces](#12-interfaces) · [13. Security](#13-security-and-safety) · [14. Tests](#14-tests) ·
[15. Known issues](#15-known-issues) · [16. Not built yet](#16-not-built-yet) · [17. CDC](#17-cdc)

## 1. Purpose

Analytics on a production Postgres is slow and loads the database the app depends on. pg2lake copies tables into open
lakehouse formats, checks the copy against the source, keeps the resulting tables healthy, and measures what each
format and engine costs.

Plain Postgres → Iceberg export is a crowded space. Three things are meant to set pg2lake apart:

1. **Healthy layout at write time:** target file size, partitioning, sorting.
2. **The doctor:** a health score for Iceberg tables, plus fixes. This is the part most likely to have real users.
3. **Numbers:** formats and engines compared on the same data, including the cases where Postgres wins.

## 2. Status

| Area | State |
|---|---|
| Six file formats: Parquet, ORC, Avro, Vortex, Lance, Arrow IPC | Working |
| Copies in S3, and services like it | Working for Parquet, ORC, Avro, Lance and Arrow IPC, read with DuckDB. Tested with AWS and SeaweedFS |
| Table formats: Iceberg and Delta over the Parquet copy; Lance is its own | Working |
| Engines: DuckDB, ClickHouse (chDB), Spark (Docker) | Working |
| Verify | Working for Postgres and MySQL, row by row ([section 9](#9-verification)) |
| Query comparison, benchmarks | Working for Postgres |
| Doctor: score, plan, apply, rollback | Working for Iceberg |
| Python API, CLI, Streamlit UI | Working |
| MySQL / MariaDB source | Convert, register, verify and storage; no live queries or benchmarks |
| PyPI release | Not published; no licence chosen |
| CDC | Postgres → Iceberg, on local disk or in S3, works from the UI, CLI and Python, several per connection ([cdc.md](cdc.md)). MySQL → Iceberg too, not finished: see [cdc.md](cdc.md#mysql) |

Every copy today is a **full copy**. There is no incremental refresh: `sync` reads the whole table again.

## 3. End-to-end flow

```
Postgres / MySQL
   │  DuckDB ATTACH ... AS src (READ_ONLY)
   ▼
SELECT * REPLACE (type fixes), partition helper FROM src.schema.table ORDER BY sort columns
   │
   ├─ DuckDB COPY ─────────────▶ out/parquet/<t>/ ──register──▶ Iceberg  warehouse/<ns>/<t>/metadata/
   │                                     └─────────register──▶ Delta    out/parquet/<t>/_delta_log/
   └─ Arrow batches (131,072 rows) ─▶ ORC · Avro · Vortex · Lance · Arrow IPC
   ▼
recorded in warehouse/pg2lake.db
   ▼
same SQL on the source and on every engine × copy ─▶ results compared, median / min / p95
```

| Module (`src/pg2lake/`) | Role |
|---|---|
| `connection/config.py` | `Settings`; one data folder per database |
| `sources/` | One folder per database kind (`postgres/`, `mysql/`), shared files beside them, dispatched by `Settings.kind` |
| `connection/duck.py` | DuckDB connections and extension loading |
| `copies/export.py` | Builds the source query, runs the writer, records the conversion |
| `copies/formats.py` | One writer per file format, atomic swap, measuring, how DuckDB reads each |
| `copies/catalog.py` | The pg2lake catalog (SQLite): conversions and registrations |
| `copies/lakehouse.py` | Iceberg catalog and registration; DuckDB views over every copy |
| `copies/tableformats.py` | Register as Iceberg or Delta; `ok` / `stale` / `broken` status |
| `query/engines.py` | DuckDB, ClickHouse and Spark behind one interface |
| `query/compare.py`, `verify/rowcheck.py`, `query/runner.py` | Run, time, compare; totals per column; row-by-row check |
| `verify/fingerprint.py` | The fingerprint of a table's rows, saved with each copy |
| `doctor/health.py`, `doctor/maintenance.py` | Health score; plan, apply, verify, roll back |
| `copies/disk_use.py`, `query/benchmark.py`, `query/presets.py` | Size report, saved benchmarks, example queries |
| `api.py`, `cli/main.py`, `ui/app.py` | Python API, command line, Streamlit UI |

## 4. Sources

Every source is attached to DuckDB as `src`, so exports always read `src.<schema>.<table>`. A source module provides
connection parsing, introspection (tables, columns, sizes), password redaction and the attach step.

| | Postgres | MySQL / MariaDB |
|---|---|---|
| Reads data through | DuckDB `postgres` extension | DuckDB `mysql` extension |
| Introspection | psycopg (needed for exact, partition-aware sizes) | `information_schema`, through DuckDB |
| `schema` means | a schema (default `public`) | a database, from the URL or `--schema`; no default |
| Table sizes | exact | InnoDB's estimates |
| Convert, Register, Verify, Storage, `tables` | yes | yes |
| Doctor | yes | doesn't query the source, but untested with MySQL copies |
| Query, Benchmark | yes | **no**: live SQL is Postgres-only (`compare.LIVE_QUERY_KINDS`) |

**Settings and secrets.** No login is in the code. The source, its password, the folders and the Spark address come from
options, `PG2LAKE_*` variables or `pg2lake.toml`, in that order. Git ignores the file. Its password is only used with its
own URL. A new setting goes into `config_file.SETTINGS` and the template `pg2lake.example.toml`; a test compares them.

**Data folders.** A local Postgres on port 5432 with the database `postgres` uses `./out` and `./warehouse`. Any other database gets
`pg2lake-data/<host>-<db>-<schema>-<hash>/`. `catalog.claim` ties a folder to one source, because copies are named
after tables only and a second database would overwrite the first.

## 5. Conversion

1. Check the table and the partition and sort columns, so a typo fails before any data is read.
2. Decide type conversions (`export.portable_columns`).
3. Build one `SELECT` with those conversions, the partition helper column and `ORDER BY`.
4. Write to a hidden `.<table>.writing-<pid>` folder, then swap it in. A failed write leaves the old copy in place.
5. Count data and metadata files, and record the conversion.

Each format reads the source again; nothing is converted from another copy.

| Format | Writer | How files reach the target size (default 256 MB) |
|---|---|---|
| Parquet | DuckDB `COPY`, zstd | `FILE_SIZE_BYTES`; the only format that can be partitioned |
| ORC | pyarrow, zstd | size checked after each batch |
| Avro | fastavro, deflate | size checked after each batch; slow, one Python dict per row |
| Vortex | DuckDB `COPY (FORMAT vortex)` | rows per file estimated from a probe file |
| Lance | `lance.write_dataset` | `max_bytes_per_file` |
| Arrow IPC | pyarrow, zstd | size checked after each batch |

**Partitioning** (`year`, `month`, `day`, `identity`) uses a helper column, `__pg2lake_part`, that becomes folder names
and is hidden from queries.

**Type handling.** These conversions are identical in every format, and each one is reported and recorded:

| Source type | Stored as |
|---|---|
| uuid, enum, time, interval, bit, 128-bit integers | text |
| arrays, composite types | JSON text |
| `json`, `jsonb`, MySQL `json` | the same text; DuckDB reads them as text |
| a column DuckDB types as `JSON` (Amazon Redshift's `SUPER`, not tested there) | the same text |
| Postgres `numeric` without a precision | double, about 15 digits. **Lossy, and flagged** |
| Unsigned integers (MySQL) | the next larger signed type; 64-bit becomes `decimal(20,0)` |
| MySQL `tinyint(1)` and `boolean` | a small integer, not true/false: the column can hold other values |
| MySQL `timestamp` | the time in UTC, whatever the server's time zone |
| MySQL zero dates (`0000-00-00`) | NULL, see [K33](#15-known-issues) |
| MySQL `decimal` of more than 38 digits | double, about 15 digits: lossy, and flagged |

Some formats also return a different type for the same value: ORC timestamps become nanosecond, Avro `smallint` becomes
`integer`, and Avro `timestamptz` loses its zone (`formats.TYPE_CHANGES`).

## 6. Table formats

Registering writes metadata over the existing Parquet files and copies no data. Iceberg uses PyIceberg `add_files`;
Delta uses delta-rs `convert_to_deltalake`. Both point at the same files.

| State | Meaning | Queried? |
|---|---|---|
| `ok` | every file exists at its recorded size and belongs to the current Parquet conversion | yes |
| `stale` | Parquet was converted again after registering | no, reported |
| `broken` | files are missing or resized, or the metadata is unreadable | no, reported |
| `not registered` | no such table | no |

`stale` matters because DuckDB reuses file names such as `data_0.parquet`. Old metadata would point at files with the
right names and different contents, and file skipping could then return wrong answers.

**What a refresh does.** Tested by converting, registering, repairing, then converting again:

| Step | Iceberg | Delta |
|---|---|---|
| Convert and register | ok, score 60 | ok |
| `doctor --apply` | ok, score 100, now has its own files | ok, unchanged |
| Register Iceberg again | kept as it is (`--replace` goes back to the Parquet copy) | ok, unchanged |
| Convert to Parquet again | registered again, ok, score still 100: the new copy is in the repaired layout | registered again, ok, same files |

## 7. Catalog and files on disk

```
out/<format>/<table>/                 converted files (Lance: out/lance/<table>.lance/); or in a chosen folder
out/parquet/<table>/_delta_log/       Delta's log
warehouse/catalog.db                  Iceberg catalog (PyIceberg, SQLite)
warehouse/pg2lake.db                  pg2lake catalog (SQLite)
warehouse/<namespace>/<table>/        Iceberg metadata/, plus data/ after doctor --apply
warehouse/cdc-replications/<name>/    the same again for every replication but the first
benchmarks/<timestamp>/               exported benchmark reports
```

| Table in `pg2lake.db` | Holds |
|---|---|
| `conversions` | one row per conversion: location, layout options, type changes, files, bytes, seconds, source size |
| `registrations` | one row per registration, with the conversion it points at |
| `source` | the one database this folder belongs to |
| `benchmarks` | saved benchmark runs, as JSON |
| `maintenance` | `doctor --apply` runs, before and after, as JSON |

The current copy is the latest conversion whose folder still exists. Iceberg metadata and the catalog store
**absolute paths**, so a data folder can't be moved.

## 8. Query engines

Plain table names resolve to one copy at a time, so the same SQL text runs everywhere. A key names the pair:
`orc` is DuckDB on ORC, `clickhouse:orc` is ClickHouse on the same files.

| | Parquet | ORC | Avro | Vortex | Lance | Arrow IPC | Iceberg | Delta |
|---|---|---|---|---|---|---|---|---|
| DuckDB | ✓ | via pyarrow | ✓ | ✓ | ✓ | via pyarrow | ✓ | ✓ |
| ClickHouse (chDB) | ✓ | ✓ | ✓ | ✗ | ✗ | ✓ | ✓ | ✗ |
| Spark 4.1 (Docker) | ✓ | ✓, not `timestamptz` | ✓ | ✗ | ✗ | ✗ | ✓ | ✓ |

- **DuckDB** has one schema per copy type, selected with `search_path`.
- **ClickHouse** runs inside the Python process, with one shared session. It changes the working directory to `/`
  during each call, because `icebergLocal` only reads below the current directory.
- **Spark** is offered only when port 15002 answers. Its container sees only this repository's `out/`, `warehouse/`
  and `pg2lake-data/`; copies elsewhere are reported as problems.
- Pairs an engine can't read are listed as "not supported", and formats a table in the query was never copied to as
  "no copy", with the reason. A failed query is stored in the result, so
  one broken copy doesn't stop a comparison.

## 9. Verification

**Query comparison** (`query`, `bench`): results are compared with Postgres, ignoring row order. Integers and decimals
must be exactly equal; floats allow 1e-9 relative difference. Decimals computed to different precision are compared at
the shorter one, only at 4 or more decimal places. Results over 10,000 rows are timed but not compared.

**Table check** (`verify`, `sync`): two independent checks, and both must pass.

| Check | What it compares | Computed by |
|---|---|---|
| Rows (`verify/rowcheck.py`) | a hash of every whole row, added up over the table | DuckDB, reading both the source and the copy |
| Totals (`compare.verify_sql`) | per column: sum, min/max, text length, true count, non-null count | Postgres itself, against each engine reading the copy |

The row check finds a missing, extra, duplicated or changed row in any column, reports how many rows differ, and shows
the first from each side. That example contains real data from the table. The totals are kept because DuckDB also made
the copy: a DuckDB reading error would affect both sides of the row check, but not Postgres's own totals.

Limits:

- Rows are compared after the type conversions in section 5, so digits lost from a `numeric` without a precision
  are not reported.
- ClickHouse and Spark results rest on their totals: the files are proven row by row, those engines' reading isn't.
- MySQL can't run the same SQL, so DuckDB computes its totals too, and there is no independent check.

A replicated table is brought up to date and read at one position of Postgres's log on both sides, so it can be checked while
it changes. `verify` says "waiting" (exit code 3) if that takes over `--timeout`. See [verification.md](verification.md).

On SF1 `lineitem` (6 million rows, 13 engine × copy pairs), `verify` takes 17.4 s, against 13.1 s with totals only.

`doctor --apply` uses the same row hash, plus totals, before and after a rewrite.

**Timing:** one separate first run, then N runs giving median, min and p95, including fetching the result.

All sessions run in UTC.

## 10. The doctor

`doctor` reads Iceberg metadata only and scores a table from 0 to 100:

| Check | Weight | Loses points for |
|---|---:|---|
| Small files | 30 | files the data doesn't need, including those caused by tiny partitions |
| Delete files | 20 | deletes that every reader has to merge |
| Sort quality | 20 | files whose min/max ranges overlap on the sort key |
| Partitioning | 15 | partitions under 16 MB, or heavily skewed |
| Snapshots | 10 | snapshots past the retention (5 days) |
| Manifests | 5 | many small manifests (20 or more) |

`--dry-run` prints the plan. `--apply` runs it:

1. **Rewrite** the current snapshot with deletes applied, sorted, near the target size and with coarser partitioning if
   needed, in one Iceberg transaction.
2. **Compare fingerprints** before and after. On a difference, point the catalog back at the old metadata and delete
   the new files.
3. **Expire** old snapshots and **remove orphans**, only inside the table's own warehouse folder.

The shared Parquet copy is never changed. Delta is left out because optimising it would rewrite those shared files.

**Measured on TPC-H SF1 `lineitem`:** score 60 → 100, files 84 → 7, size 135.7 → 158.7 MB. Local queries **did not
get faster**. On S3, over a slow connection, three analytics queries got 2.7 to 4.8 times faster and one point lookup 2.3 times
slower: [doctor.md](doctor.md#fixing-it---apply).

## 11. Storage and benchmarks

`storage` reports bytes and file counts per format next to the source. Iceberg and Delta rows are marked as sharing
Parquet's files, so they aren't counted twice. `bench` runs every example query on every pair, and saves results,
storage and environment.

From [the saved SF1 run](../benchmarks/2026-12-15-tpch-sf1/report.md) (6 million `lineitem` rows, one laptop, local disk):

- All 108 query results matched Postgres.
- The Parquet copy is 6.6× smaller than the Postgres table with its indexes.
- On the five analytics queries, DuckDB on Vortex was 38–84× faster than Postgres.
- **Postgres won the indexed point lookup** by 25× or more: 0.21 ms against 5.2 ms.

## 12. Interfaces

- **CLI:** `convert` (alias `export`), `register`, `sync`, `verify`, `checks`, `query`, `bench`, `storage`, `catalog`, `tables`,
  `doctor`, `ui`. Bad input exits 2; a mismatch exits 1, a copy older than its source 4.
- **Python:** `pg2lake.connect(url, password=...)` returns a `Lake` with `convert`, `register`, `storage`, `verify`, `checks`,
  `query`, `sql` and `doctor`. Results are lists of dicts, except `doctor`, which returns one dict.
- **UI:** the home page lists the connections (`ui/views/home.py`, saved without passwords by `connection/connections.py`). Opening one gives
  Overview, Tables (columns, rows, a query on source and copies, files and downloads per copy), Replication, History, Snapshots,
  Changes, Convert, Verify (each copy's last result, earlier checks), Storage, Doctor, Query and Benchmark, each ending with what is "Coming soon" there (`ui/parts/roadmap.py`). Every page follows one pattern
  ([architecture.md](architecture.md#interface-pattern)). MongoDB, Oracle, Snowflake and BigQuery are placeholders.

Defaults differ in one place: `verify` uses every available engine in the CLI, but only DuckDB in Python.

## 13. Security and safety

- Source connections are read-only. Postgres queries also have a 120-second timeout.
- Only one `SELECT` or `WITH` statement is accepted.
- Passwords are kept out of the catalog and the UI, and redacted from connection errors. The CLI passes them to the UI process through its environment, not its arguments.
- **The UI is a local tool.** It has no login, and a query on a DuckDB copy can read any file the process can, for
  example with `read_text('/etc/hosts')`. Don't expose it on a network.

## 14. Tests

On 2026-12-23, with a disposable Postgres 17 and MariaDB 11, **108 tests passed**. Only the Spark module was skipped.
These need a server, and are skipped without one:

| Tests | Need |
|---|---|
| `test_spark.py` | `docker compose up -d spark` |
| `test_byo_postgres.py` (uuid, json, arrays, enums, time zones, partitioned tables, swapped values) | `PG2LAKE_TEST_PG` set to a disposable Postgres |
| `test_json_columns.py` (JSON columns keep their text; one test needs no server) | `PG2LAKE_TEST_PG`, and `PG2LAKE_TEST_MYSQL` |
| `test_mysql.py` (convert, register, verify, a changed row, passwords, TLS, unsigned integers) | `PG2LAKE_TEST_MYSQL` set to a disposable MySQL |
| `test_mysql_values.py` (values read from MySQL's binlog against the first copy: every type, JSON, refused types) | `PG2LAKE_TEST_MYSQL`, for the part with a server; not MariaDB |
| `test_mysql_setup.py` (what MySQL needs before replication; the commands shown are run and must repair it) | `PG2LAKE_TEST_MYSQL`, for the part with a server; not MariaDB |
| `test_mysql_first_copy.py` (the first copy plus the binlog after it is what MySQL has, while others write; both isolation levels) | `PG2LAKE_TEST_MYSQL`, for the part with a server; not MariaDB |
| `test_connection_check.py` (testing a connection, and its button: rights added one by one with the SQL that is shown, wrong password, row-level security) | `PG2LAKE_TEST_CDC_PG` and `PG2LAKE_TEST_MYSQL`, for the parts with a server |
| `test_check_warnings.py` (warnings of `check` on the command line and the page) | Nothing |
| `test_cdc_new_files.py` (a write that fails leaves no data files, also none that were written at the same time) | Nothing |
| `test_mysql_collector.py` (saving MySQL's log: killed and cut off at random, silent connections, a deleted, reset or shortened log, a full disk, large transactions) | `PG2LAKE_TEST_MYSQL`, for the part with a server; not MariaDB. It deletes the server's binlog |
| `test_mysql_cdc.py` (MySQL's changes in the copy: every type, killed at random, errors between the steps, statements that stop it, a deleted log, a full limit, a nearly full disk, S3 away) | `PG2LAKE_TEST_MYSQL`, for the part with a server; not MariaDB. It deletes the server's binlog. For S3 also `PG2LAKE_TEST_S3`, see `test_s3.py` |
| `test_cdc_full_disk.py` (a full disk: cleaning up first, the schedule goes on by itself, nothing is left of failed runs) | `PG2LAKE_TEST_CDC_PG` |
| `test_disk_space.py` (recognising a full disk in the errors of each library, what stays free, locks without room) | Nothing |
| `test_mysql_verify.py` (`verify` on tables replicated from MySQL, while an application writes) | `PG2LAKE_TEST_MYSQL`; not MariaDB |
| `test_mysql_cascades.py` (child tables changed by foreign keys are copied again: every kind, parents that aren't replicated, random writes, cut off anywhere) | `PG2LAKE_TEST_MYSQL`, for the part with a server; not MariaDB |
| `test_mysql_hidden.py` (sessions that turn MySQL's logging off are seen and told once, and so are statistics that are off, full or cut off, and looking that fails; also while the saved log is full, and during a large transaction) | `PG2LAKE_TEST_MYSQL`, for the part with a server; not MariaDB |
| `test_cdc_newer_plan.py` (a plan saved by a newer version is shown, never changed) | nothing |
| `test_app_mysql_replication.py` (the Replication page for MySQL: setup, settings, warnings, copying again after a confirmation) | `PG2LAKE_TEST_MYSQL`, for the part with a server; not MariaDB. It deletes the server's binlog |
| `test_app_mysql_history.py` (Snapshots, History and Changes for MySQL: a change's proof, tables copied again) | `PG2LAKE_TEST_MYSQL`; not MariaDB |
| `test_start_over.py` (copying all tables of a replication again, also after a failure) | `PG2LAKE_TEST_CDC_PG` |
| `test_load_tpch.py` (the test-data script `scripts/load_tpch.py`: every value, `--replace`, rollback) | `PG2LAKE_TEST_PG`, `PG2LAKE_TEST_MYSQL` and `PG2LAKE_TEST_MONGODB=mongodb://USER:PASSWORD@HOST:PORT` (with `uv sync --extra mongodb`), each for its own database |
| `test_load_tpch_cli.py` (the questions of `scripts/load_tpch_cli.py`, a wrong password, no terminal, passwords never shown) | `PG2LAKE_TEST_PG` and `PG2LAKE_TEST_MYSQL`, for the two real loads |
| `test_test_database.py` (one real start, load and delete) | `PG2LAKE_TEST_DOCKER=1` and Docker |
| `test_s3.py` | `PG2LAKE_TEST_S3=http://KEY:SECRET@127.0.0.1:8333`, a disposable S3 server, such as `docker run -p 127.0.0.1:8333:8333 -v $PWD/s3.json:/etc/s3.json chrislusf/seaweedfs server -s3 -s3.config=/etc/s3.json` with a login in `s3.json`. Or `s3://bucket/folder` in a real bucket, with the keys in the `AWS_*` variables |
| `test_cdc_recovery.py` | `PG2LAKE_TEST_CDC_PG`, `PG2LAKE_TEST_MYSQL` and `PG2LAKE_TEST_S3` (see `test_s3.py`), each for its own part. It deletes the MySQL server's binlog |
| `test_cdc_s3.py` | `PG2LAKE_TEST_CDC_PG` and `PG2LAKE_TEST_S3`. Add `PG2LAKE_TEST_CDC_S3=1` to run the other replication tests in S3 too |

So the default test run never reads from a real source database. The interface tests run pages without a browser.

GitHub runs all of them for every pull request (`.github/workflows/tests.yml`), on Linux with the servers in
`tests/services/`, and those that need no server on macOS too. Windows isn't tested.

## 15. Known issues

Since 2026-12-29 these, and what is planned, are also [GitHub issues](https://github.com/aaadddi/pg2lake/issues), with the K number in the title.

"Reproduced" means a script showed the problem on 2026-12-23. "From code" means it follows from reading the code.

**Fixed on 2026-12-23:** K1 (`verify` missed values swapped between rows, and other changes that kept the totals), K2
(`verify` and `sync` failed for MySQL) and K7 (`doctor --apply` failed on column names with spaces).

**Fixed on 2026-12-25:** K3 (unsigned integers failed in ORC, Avro and Iceberg), K4 (MySQL URLs were misread, and TLS
options dropped), K6 (a password in an error message) and K18 (`public` as MySQL's default database). Also a MySQL
password with a space, quote or `?` could never connect, a `tinyint(1)` such as 5 was copied as `true`, and a
`timestamp` depended on the server's time zone. `verify` could see neither. K32 (an Avro copy couldn't be read
if a column name had a space or other special character).

**Fixed on 2026-12-26:** `verify` on a replicated table that was changing reported differences that weren't faults (part of
K16), and an open `Lake` kept reading the version it was opened with after another process had replicated changes. A second conversion to Vortex in
one process couldn't be read there, because DuckDB's Vortex reader remembers files by their path.

**Fixed on 2026-12-30:** replication lost deletes without an error after a primary key or `REPLICA IDENTITY` was changed
([issue 84](https://github.com/aaadddi/pg2lake/issues/84)). Replication from an older copy of the project folder lost changes without an error
([issue 79](https://github.com/aaadddi/pg2lake/issues/79)).

**Fixed on 2026-12-27:** K12 (a failed first conversion kept the folder for that database) and K23 (a partitioned copy of an
empty table had no files). `doctor` on a table that isn't in Iceberg showed a Python error. A registration that failed
left an Iceberg table without data behind, and every later `pg2lake query` failed because of it.

**Fixed on 2026-12-29:** K19 (a folder's note left out the kind of database, so Postgres and MySQL at the same address, port and
names looked the same). The note now also holds the connection's id.

**Fixed on 2027-01-02:** K5 (converting or registering again undid the doctor's repairs, and converting removed Delta's log). On
`lineitem` with a partition per month, the score went 60 → 91 with the repair and back to 60; now it stays 91, and `verify` finds
all 6,001,216 rows in Parquet, Iceberg and Delta.

**Fixed on 2027-01-02:** replication couldn't recover from a full disk ([#81](https://github.com/aaadddi/pg2lake/issues/81)): it cleaned up only after a
run that worked. Now it cleans up first, leaves 100 MB free and keeps trying. Nothing was ever damaged by it.

**Fixed on 2027-01-02:** K9 (a column that DuckDB types as `JSON` couldn't be registered as Iceberg). It is now written as
text. `json` and `jsonb` columns of Postgres, MySQL and MariaDB never arrived that way, so their copies were always right.
A copy that does have such a column must be converted again.

### Fix soon

| # | Problem | Evidence |
|---|---|---|
| K8 | Avro can't store infinite dates, and an ORC copy with a timestamp outside about 1677 to 2262 can't be read. Both formats are to be removed (#114). Iceberg, Delta, replication, `verify` and query results keep infinite dates exactly (fixed 2027-01-02); ClickHouse and Spark don't know them | Reproduced |
| K10 | `doctor --apply` loads the whole table into memory | From code (`to_arrow()`) |
| K11 | Vortex holds a whole file's rows in memory, uncompressed | From code |
| K13 | A killed conversion leaves its `.writing-<pid>` folder behind for good | Reproduced |
| K14 | Nothing stops two conversions of one table running at once, and a query during the swap can fail | From code |
| K15 | Only Postgres queries have a timeout | From code |

### Smaller gaps

| # | Problem |
|---|---|
| K16 | Copies of different tables, or different formats of one table, come from different moments. `verify` compares replicated tables at one moment, and says of the others whether the source or the copy changed (fixed 2026-12-26) |
| K17 | The UI can't partition when converting, and silently ignores misspelled sort columns |
| K34 | Column names: Lance can't convert one with a dot (it says so) or be queried with a double quote in one, and Vortex changes a double quote or backslash (`verify` reports both) |
| K35 | S3: programs other than pg2lake that read a copy's folder can see old and new files together for a few seconds while it is replaced |
| K36 | Replicated tables in S3 can only be found through the catalog in `warehouse/` on one computer: without it, the files are there but not which are current |
| K33 | MySQL: zero dates (`0000-00-00`) become NULL, because no format can store them, and the conversion doesn't say so |
| K39 | MySQL: a table with a partly zero date, such as `2024-00-10`, can't be read at all: "Date out of range". Reproduced on 2026-12-29 |
| K31 | MySQL: the server's host name is never checked against its certificate (a limit of DuckDB's reader), so `verify_identity` is refused |
| K20 | Delta has no min/max for text columns (a delta-rs limit), so string filters can't skip files |
| K21 | Rewritten Iceberg files were 17% larger, because pyarrow compressed less well than DuckDB |
| K24 | CDC rewrites whole files, because PyIceberg can't write delete files: one changed row rewrote 68 MB |
| K25 | CDC refuses partitioned tables, tables with generated columns, and `interval`, range, composite and most array types |
| K27 | The CDC change log is evidence, not tamper-proof: files in `warehouse/cdc-log` aren't signed |
| K37 | When a replication moves to another folder, the rows of earlier snapshots stay behind, also those of manual ones |
| K38 | Every replication reads Postgres's whole log by itself, so several of the same tables cost that many reads |
| K40 | Replication with a ready-made publication for all tables or a whole schema: a table that is made `UNLOGGED` or moved to another schema for a while loses changes without a trace. A publication that names the tables avoids it, and `cdc check` says so: [cdc.md](cdc.md#a-publication-that-an-administrator-made). Reproduced on 2026-12-31 |
| K41 | Replications from before 2026-12-31 on Postgres 18 or later: if someone deleted pg2lake's publication and made it again with the same tables in the same order, before the first run with a newer version, changes made in between are missing without a trace. `verify` counts the rows that still differ and shows examples, but can't notice changes that were undone since, which the change log lacks: [cdc.md](cdc.md#tables-that-change-names). Reproduced on 2027-01-01 |
| K28 | The change log more than doubled the memory for a 1,000,000-row transaction (1.3 → 2.9 GB) |
| K29 | **High priority.** The schedule doesn't start by itself after a restart of the computer. The home page lists what was interrupted and goes on with it, but only once pg2lake is opened; until then the database may delete changes. Starting at boot: [#90](https://github.com/aaadddi/pg2lake/issues/90) |
| K22 | `generate_iceberg.py` and `sql/pg_to_paraquet.sql` are superseded experiments that could be deleted |

## 16. Not built yet

- **Release:** publish to PyPI.
- **CDC** to Google Cloud Storage, and for formats other than Iceberg; see section 17.
- **More of S3:** Delta tables there, Iceberg from a converted copy, reading with ClickHouse and Spark, and Vortex. Then Google Cloud Storage and
  Snowflake.
- **Benchmarks on object storage:** the doctor's fixes were measured once, on one table over a slow connection. Still needed: inside AWS, and larger.
- **Naive vs pg2lake export benchmark:** one of the project's three claims, not yet measured as a benchmark.
- **MySQL** live queries and benchmarks.
- **MySQL replication, and SQL Server as a source:** designed: [design-mysql-sqlserver.md](design-mysql-sqlserver.md). Built so far: reading
  replication from MySQL. Missing: starting by itself after a restart (K29).
- **Other sources:** Oracle and MongoDB need separate pipelines; Snowflake and BigQuery are only placeholders.
- **Doctor for Delta**, and automatic or scheduled maintenance.
- A full type-mapping report.

## 17. CDC

Version 1 keeps Iceberg copies of Postgres tables up to date. Design, limits and measurements: [cdc.md](cdc.md). How the
open design questions were answered:

| Question | Version 1 |
|---|---|
| All formats or Iceberg only? | Iceberg only. The other formats stay full copies |
| Which engines? | Any that reads Iceberg, unchanged. Checked with DuckDB and ClickHouse; Spark not tested |
| What proves a change? | The change log: old and new values, commit time, transaction, position and the original message |
| Scheduled or continuous? | Both: `cdc run --once`, or `cdc run` repeating at the planned interval |
| No primary key? | Works: complete rows are compared, using `REPLICA IDENTITY FULL` |
| Schema changes? | Replication stops with the reason; start over with a new snapshot |
| Several destinations? | Several replications, each with its own slot, schedule and history |
| `TRUNCATE`? | Applied |
| Delay? | The planned interval (default 60 s) plus the run |

Replicated tables are never refreshed by `convert`: it leaves them alone, `doctor --apply` works between runs, and `register`
refuses them.
