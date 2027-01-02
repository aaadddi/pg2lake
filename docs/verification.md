# Verification and timing

Speed numbers mean nothing unless every copy returns the same answer as Postgres. pg2lake checks
that in two ways, and is explicit about how it times queries.

## 1. Whole tables: `pg2lake verify`

Every copy must pass two independent checks (`runner.verify_all`).

**Rows** (`rowcheck.RowCheck`). DuckDB reads the source and the copy, hashes every whole row, and adds the hashes up:
`SUM(hash(hash(col1, col2, ...)))`. The sum ignores row order, so nothing is sorted, and it changes when a row is
missing, extra, duplicated or changed in any column. The source is hashed once per table and each copy once. A copy's
column may have another type only if it holds the same values (`rowcheck._family`: integer widths, timestamp precision,
JSON as text); any other difference fails. When the sums differ, a second pass counts the differing rows and shows the
first from each side.

**Totals** (`compare.verify_sql`). One query summarises the table in a single row:

| Column type (in Postgres) | Fingerprint |
|---|---|
| every table | `COUNT(*)` |
| numbers (`smallint` … `numeric`, `real`, `double`) | `SUM(col)` |
| dates and timestamps | `MIN(col)`, `MAX(col)` |
| text | `SUM(LENGTH(col))` |
| every column | `COUNT(col)` (non-null count) |

Postgres runs it once per table, and every engine runs the same SQL on every copy it reads. For lineitem, that is 36
values over 6 million rows.

**Why both.** Totals alone can't see values swapped between rows, text replaced by text of the same length, or a date
changed between the min and the max. The row check sees all of those, but uses the reader that made the copy, so a
DuckDB reading error would affect both sides. Postgres's own totals don't depend on DuckDB.

**What is still not proven.** Rows are compared after the documented type conversions, so digits lost from a `numeric`
without a precision aren't reported. ClickHouse and Spark are checked by totals only, on files whose rows are proven;
uuid, json, array and enum columns count only non-null values there, and the output lists them. For MySQL, DuckDB
computes the reference totals too, because MySQL can't run the same SQL.

`pg2lake verify` exits 1 if any copy differs or fails (4 if the source only changed after the copy was made, see below), and also if a registered table was left
out as broken or stale. `--formats` and `--engines` narrow what is checked (`targets` and `engines` in Python), and only the chosen copies are read:
with `--formats iceberg`, a Parquet copy in S3 isn't touched. The Verify page has the same choice.

### Copies made once: which side changed?

A copy made by `convert` stays as it was made, so it stops matching when the source changes. That is no fault of the copy, and
`verify` tells the two apart. `convert` saves a fingerprint of the rows it writes (`verify/fingerprint.py`), and when a copy doesn't
equal the source, the copy is compared with that:

| The copy | Status | CLI exit code |
|---|---|---|
| still holds what was written to it | outdated: the source changed since. Convert again | 4 (0 for `sync`, which has just made the copy) |
| doesn't | different: the copy is damaged or was changed | 1 |
| has no usable fingerprint | different: either could be the reason. Convert again to get one | 1 |

- **It is of exactly the rows written.** The hashes are taken inside the query that writes the copy, so the source isn't read a
  second time, and a source that changes during the copy makes no difference. Tested with a busy Postgres and MySQL, there also
  with MyISAM tables, which have no snapshots.
- Iceberg and Delta tables use the fingerprint of the Parquet copy they were made from. `maintenance --apply` keeps the rows, so it
  still holds.
- A copy has no usable fingerprint if it was made by an earlier pg2lake, or with another DuckDB version, which may hash
  differently. An Iceberg table made by replication has none either.
- **What it can't prove:** a value misread from the source is in the fingerprint too. Only a comparison with the source finds
  that, so an outdated copy isn't proven to have been right. ClickHouse and Spark aren't checked on an outdated copy, because
  their totals need a source that is the same. The fingerprint isn't protected against someone who changes the catalog too.
- **Cost:** none that could be measured. 3 million rows took 2.93 s without it and 2.99 s with it to Parquet, and 2.51 s and
  2.47 s to Arrow (median of 6, local Postgres).

### Saved results

Every check is saved in `warehouse/pg2lake.db` (`verify/checks.py`), whether it was started from the command line, Python or the
interface: when, how long, the result of each copy and engine and, for a replicated table, the log position and Iceberg
version. `pg2lake checks [TABLE]`, `Lake.checks()` and the interface's Verify page show them. The newest 500 per table are kept.

- **Example rows are not saved.** They are data from the table, and a saved check would outlive the row. Check again to see one.
- **An old result doesn't speak for a new copy.** The Verify page shows a copy as not checked if it was made after its last check.
- A saved result says what was true at that moment, not that the copy is still identical.

### Replicated tables: both sides at one moment

A table that changes all the time never equals its copy if one side is read later than the other. For a replicated table,
`verify` therefore fixes both sides first (`cdc/moment.py`):

1. It gets a snapshot of the source together with its exact position in the log. Postgres gives both when a temporary replication
   slot is created. For MySQL, the table is locked against writes for about a millisecond, in which the snapshot is opened and the
   position is read. Asking for them one after the other could give two different moments.
2. Under the replication lock, it applies the changes up to that position to the copy, and none after it.
3. It notes the copy's Iceberg version, and lets replication go on. The rows, the source's totals and every engine then
   read that snapshot and that version, however long it takes. Clean-up leaves old files alone meanwhile.

So a difference is a real one. Each result has a status:

| Status | Meaning | CLI exit code |
|---|---|---|
| matched | identical at the log position given | 0 |
| different | not identical | 1 |
| failed | couldn't be checked: a changed column, a lost snapshot, S3 away. Never falls back to the live table | 1 |
| outdated | the rows differ, and the source may have changed some without logging it (MySQL before 9.6, foreign keys). That is the likely cause, but not proven: the copy could also be damaged. The message says when the table is copied again; if it differs after that, the copy is wrong. If the rows are the same, the result is matched | 4 |
| waiting | the copy couldn't be brought up to date within `--timeout` (60 s). Nothing was compared: try again | 3 |

What to know:

- `verify` writes to the copy: it applies the waiting changes, like `cdc run --once`.
- A transaction that has written something and stays open holds up step 1. That is the usual reason for "waiting". In Postgres it can be
  in any database of the server, in MySQL only one that changed this table.
- **Postgres:** it needs one free replication slot for a moment, and keeps a transaction open while reading, so Postgres can't remove dead
  rows meanwhile. Reads and writes go on. `TRUNCATE` and `ALTER TABLE` wait until the check ends, and statements that come
  after them wait too; the check gives up after 10 s in that case.
- **MySQL:** the application goes on writing while `verify` waits for the lock (tested on 8.0, 8.4 and 9.6). `ALTER TABLE` and
  `TRUNCATE` wait until the check ends, and statements that come after them wait too. Only one session can show the snapshot, so if
  another copy of the table can't be read, the check goes on with what it had read of the source before.
- **MySQL's totals** are computed by DuckDB, which also compares the rows, so they aren't an independent check as Postgres's own are.
- If the application writes faster than pg2lake can read its log, each check has more to catch up on than the one before, and at some
  point ends with "waiting". A check only has to reach the position it noted at its start, so a longer `--timeout` can still let it finish.
- Parquet and other copies made by `convert` stay as they were made, so they are "outdated" once the source has changed.

Measured on one laptop, with an application writing about 80 transactions a second:

| Table | Changes applied | Compared | In all | Slowest transaction of the application |
|---|---|---|---|---|
| 5 million rows, copy on local disk | 0.7–2.2 s | 3.7–4.6 s | 5.4–6.2 s | 0.23 s |
| 1 million rows, copy in S3 | 19–23 s | 18–19 s | 39–45 s | 0.23 s |

Why MySQL's table is locked: with 8 sessions writing 2,000 to 4,400 rows a second, 237 snapshots with the lock all belonged to their
position. Without it, 679 of 680 didn't, and neither did any of the 74 where the position was the same before and after. The lock was held for 1 ms
(8 ms at most). It took a median of 11 to 103 ms to get it. With 64 sessions writing without a pause it took up to 2.4 s, and once more than 5 s.

Before this, `verify` straight after a replication run reported a false difference in 12 of 12 checks of two busy tables.

## 2. Query results: `pg2lake query` and the Query tab

Every query's result is compared with Postgres's by `compare.compare`:

- The column count and row count must be equal. Results over `MAX_ROWS` (10,000) rows are timed
  but not compared.
- **Row order is ignored.** Both sides are sorted with a type-tolerant key, because SQL without
  `ORDER BY` has no order, and engines differ.
- Values are normalized first. Integers and decimals become `Decimal`. Dates, and timestamps at
  midnight, become ISO dates, because Postgres `date_trunc` returns a timestamp where DuckDB
  returns a date.
- Infinite dates, and those before year 1 or after 9999, are compared as text, because Python has no such dates. DuckDB's Python client
  gives 9999-12-31 for `infinity`. If a result holds a value that could be one, the query runs once more, outside the measured
  time, to ask DuckDB which it is (`query/infinite.py`).
- Then values are compared (`compare._same`):

| Values | Rule |
|---|---|
| integers and decimals | **exactly equal** |
| computed decimals with 4+ decimal places on both sides, at different scales | equal after rounding the longer one to the shorter scale |
| a float on either side | relative tolerance 1e-9 |
| anything else | `==` |

Why exact: an early version compared numbers with a float tolerance, and it hid a +1 change in a
22-billion sum. Integers and stored decimals are never rounded.

Why the one exception: Spark's `AVG` of a `DECIMAL(15,2)` returns `DECIMAL(19,6)`, keeping 4
more digits than the input, while Postgres returns 16 digits. `25.5220058532573370` and `25.522006`
are the same average at Spark's precision. The rule only applies when both sides have 4 or more
decimal places, so stored values (TPC-H prices have 2) still compare exactly.
`tests/test_compare.py` covers both directions.

The first difference is reported with its row and column, e.g. ``row 1, column 'avg_qty':
Decimal('25.52200585…') vs Decimal('25.522006')``.

## Timing method

For each engine × target (and for Postgres):

1. **First run** (unless `--no-warmup`): timed, but kept apart as `cold`. It includes cold caches,
   Iceberg/Delta metadata loading, and Spark's first job.
2. **N timed runs** (`--runs N`, or **Timed runs** on the Query page): these give the **median** (the headline
   number), **min** and **p95**.
3. Each timing covers executing the query **and fetching the result** (up to `MAX_ROWS + 1` rows),
   because a client needs both.

`vs Postgres` is the Postgres median divided by the target's median.

### What the numbers don't say

- Everything runs on one machine, from local disk, with warm OS caches after the first run.
- DuckDB and ClickHouse run inside the Python process. Spark runs in a container and is reached
  over the network, so its times include a round trip and Spark's per-query overhead.
- Postgres is tuned for single-row lookups and writes. With an index
  (`sql/03_postgres_indexes.sql`), it wins the point-lookup preset by 20× or more. Keep that
  counterexample next to the analytics numbers.

## Tests

`uv run pytest` runs the following. The Spark tests need the container. These need a disposable database, because they delete and create tables or whole databases in it, and
are skipped without it (`pytest -rs` lists what was skipped): `test_byo_postgres.py` (`PG2LAKE_TEST_PG`), `test_cdc_verify.py`
(`PG2LAKE_TEST_CDC_PG`), `test_mysql.py` and `test_mysql_verify.py` (`PG2LAKE_TEST_MYSQL`). On GitHub they always run: a skipped test is a
failure there, except in the job that replicates to S3.

| File | What it proves |
|---|---|
| `test_formats.py` | every format round-trips a table exactly (only `TYPE_CHANGES` allowed); rolling, partitioning, atomic writes |
| `test_tableformats.py` | Iceberg and Delta share the Parquet files; stale and broken detection; no orphan metadata |
| `test_engines.py` | ClickHouse returns exactly the known answers on every target it reads; no partition column; snapshot pinned |
| `test_spark.py` | the same for Spark (skipped when it isn't running) |
| `test_compare.py` | exact integers and decimals, the computed-decimal rule, float tolerance |
| `test_query_cli.py` | `pg2lake query` options, output formats and exit codes |
| `test_benchmark.py` | a benchmark runs every pair, saves and reloads unchanged, and exports correct markdown / CSV / JSON; mismatches are reported |
| `test_connection.py` | URLs and separate passwords; passwords never shown; one folder per database; unreachable servers |
| `test_config_file.py` | `pg2lake.toml`: what wins over what, its password never shown or used with another database, mistakes refused, the template complete |
| `test_storage.py` | reported bytes and file counts equal the files on disk; shared Parquet files are marked; totals skip incomplete formats |
| `test_byo_postgres.py` | a real Postgres with uuid, json, arrays, enums, time zones, an empty and a partitioned table, on DuckDB and ClickHouse (needs `PG2LAKE_TEST_PG`, else skipped) |
| `test_json_columns.py` | JSON columns keep their exact text in Parquet, Iceberg and Delta: a column DuckDB types as `JSON`, and real ones of Postgres and MySQL (these need `PG2LAKE_TEST_PG` and `PG2LAKE_TEST_MYSQL`, else skipped) |
| `test_mysql_hidden.py` | sessions that turn MySQL's logging off are seen while they are open, however they did it, and told once; statistics that are off or full, or that the login may not read, give a warning whose command helps; looking that fails is told and goes on; logins with few connections; clocks that differ |
| `test_cdc_newer_plan.py` | a plan that a newer version saved can be shown, but not run, changed or removed, and nothing in it is lost |
| `test_mysql_verify.py` | the same for tables replicated from MySQL; a change hidden with `sql_log_bin = 0` is found; tables that foreign keys changed; a damaged copy next to good ones |
| `test_cdc_verify.py` | replicated tables: no false difference while an application writes and replication commits; a lost change is found; crashes, changed columns, open transactions, a lost snapshot |
| `test_checks.py` | what is saved and what isn't (example rows, passwords), and which results still count |
| `test_fingerprint.py` | a damaged copy and a source that changed are told apart, in every format, also when Postgres or MySQL changes during the copy |
| `test_infinite_dates.py` | infinite dates, and years before 1 or after 9999, are exact in Parquet, Iceberg and Delta, also after `maintenance --apply`; `verify` and queries tell `infinity` from 9999-12-31 |
| `test_verify.py` | copies that are wrong in a single row but keep every total are rejected, and the row is named; good copies pass in every format |
| `test_mysql_url.py` | MySQL URLs: read in full, mistakes refused, passwords never shown |
| `test_mysql.py` | a real MySQL / MariaDB: every copy matches, a changed row is found, any password connects, TLS options reach the server, unsigned integers keep their largest values (needs `PG2LAKE_TEST_MYSQL`, else skipped) |
| `test_s3.py` | a real S3 server: every format reads back exactly, a failed upload keeps the earlier copy, changed files are noticed, wrong logins and buckets are explained (needs `PG2LAKE_TEST_S3`) |
| `test_s3_login.py` | choosing the S3 login in the interface and on the command line: what is saved, that the rest of the file stays, that an ended login is never replaced by another, and that a secret is never shown (no server needed) |
| `test_cdc_s3.py` | replication to a real S3 server: a connection cut at any point loses and repeats nothing, and every table still equals its source (needs `PG2LAKE_TEST_CDC_PG` and `PG2LAKE_TEST_S3`) |
| `test_health.py` | health checks and score on hand-made table facts |
| `test_maintenance.py` | `--apply` fixes the table and keeps the data; the shared Parquet copy is untouched; a mismatch rolls everything back; re-register removes rewritten files |
| `test_mergeable.py` | the files listed as mergeable: known answers on hand-made tables, every kind of date partition, and that a real repair merges exactly those |
| `test_old_names.py` | `pg2lake doctor` and `lake.doctor()`, the names before table maintenance, give the same results and a note |

The engine tests write one small table to every format with `tests/lake_fixture.py`. The
expected answer is DuckDB's result on the source table, so no Postgres is needed.

## Benchmarks

`pg2lake bench` (or Benchmark tab → Run a new benchmark) repeats the query comparison for every
preset and saves everything as one record (`benchmark.Benchmark`):

- **environment:** OS, CPU count, Python, DuckDB / chDB / pyarrow / PyIceberg / delta-rs / Spark versions,
  Postgres version, and the pg2lake git commit, so numbers can be compared fairly later;
- **storage:** per table × format: rows, data files and bytes, average file size, metadata
  files and bytes, write time (register time for Iceberg/Delta), and size vs Postgres;
- **queries:** per query × engine × target: the same row as `pg2lake query --format json`
  (median / min / p95 / first run, every run, match, error).

Records are stored as JSON in `warehouse/pg2lake.db` (table `benchmarks`), so the Benchmark tab and
`pg2lake bench --history` / `--export ID` can reopen any run. Exports:

| File | Contents |
|---|---|
| `report.md` | environment, storage per table, then a format × engine median table per query (fastest in bold, ✗ for mismatches), and the not-supported reasons |
| `queries.csv` | one line per query × engine × target; `runs_ms` holds every timed run |
| `storage.csv` | one line per table × format |
| `benchmark.json` | the whole record |

## `maintenance --apply`

Rewriting a table is the riskiest thing pg2lake does, so `repair.apply` proves the result before it keeps it:

1. Fingerprint the current table version with DuckDB `iceberg_scan`: the hash over every whole row, the row count, then per column the sum (numbers),
   min/max (dates and times), total length (text) and non-null count.
2. Rewrite in one Iceberg transaction (new partition spec, sort order, properties and data commit together or not at all).
3. Fingerprint the new version and compare with the same rules as `verify` (`compare.compare`: integers and decimals exact).
4. On any difference: drop the catalog entry and register the previous metadata.json again (data, spec, sort order and
   properties all come back), then delete the files the rewrite wrote. Snapshots are expired only after a verified rewrite.

What is never touched: anything outside the table's own folder in the warehouse. The original data files are the
shared Parquet copy in `out/`; PyIceberg's `expire_snapshots` removes metadata only, and orphan removal only looks in
`warehouse/<schema>/<table>/data/` and `metadata/`. `test_maintenance.py` checks the Parquet copy's files (size and
mtime) are identical after `--apply`, and that Delta on the same files still reads correctly.

## Time zones

Every session (Postgres, DuckDB, ClickHouse, Spark) runs in UTC, because `date_trunc` or a cast to `date` on a
`timestamptz` depends on the session's time zone. Results are compared as moments in time: `06:30+05:30` equals
`01:00Z`, and a value that an engine returns without a zone is read as UTC.

## One query on the source and a copy (Tables page)

`sources/query.py` (`run_places`) runs one query on the source, in its own SQL, and on copies with DuckDB, three times each. It
reports the median times and compares the results as above. Results over 10,000 rows aren't compared.

- **Values are put in the form copies hold** before comparing: `real` in single precision, `char(n)` without padding, `inet`
  with its mask, JSON and arrays as JSON text. `tests/test_source_query.py` checks this for every common type.
- **MySQL's quoting is rewritten for DuckDB** (`` `name` ``, `"text"`, `#` comments). Functions are not.
- **"Different" isn't always a wrong copy.** The source may have changed since, `LIMIT` without `ORDER BY` picks any rows, and
  databases differ: `1/2` in Postgres, upper and lower case in MySQL. The page lists these. `verify` is the proof.
- **MySQL stops a slow query** through a hint in the query. MariaDB ignores that hint, so there is no time limit there.
