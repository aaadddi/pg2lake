# Architecture

New here? Start with [PROJECT.md](PROJECT.md): the whole project, including known issues.

pg2lake copies Postgres (and MySQL) tables into open file and table formats, then runs the same SQL on
Postgres and on every copy, with several engines, to show what each choice costs and whether the
answers are identical.

```
                        ┌──────────── convert ─────────────┐   register (metadata only)
Postgres ──DuckDB──▶ Arrow batches ──▶ out/parquet/<t>/ ───┬──▶ Iceberg  warehouse/<ns>/<t>/metadata/
 (source)  postgres                 ├─▶ out/orc/<t>/       └──▶ Delta    out/parquet/<t>/_delta_log/
           extension                ├─▶ out/avro/<t>/
                                    ├─▶ out/vortex/<t>/
                                    ├─▶ out/lance/<t>.lance/   (already a table format)
                                    └─▶ out/arrow/<t>/
                                               │
                    query: same SQL, N runs ◀──┘
     Postgres (reference)   DuckDB   ClickHouse (chDB)   Spark (Docker)
                    └────── results compared, timings: median / min / p95 ──────┘
```

## Modules

Each folder's `__init__.py` lists its files. New code goes in the folder of its job; only `api.py` and `formatting.py`
stay at the top.

| Module (`src/pg2lake/`) | Role |
|---|---|
| `api.py` | The Python API: `pg2lake.connect()` returns a `Lake`. |
| `connection/config.py` | `Settings` from a URL and password (API, `--url`, UI form), then `PG2LAKE_*` variables, then `pg2lake.toml`; one folder per database; password redaction. |
| `connection/config_file.py` | The settings file `pg2lake.toml`: finding, checking and creating it (`pg2lake.example.toml` is the template). `cli/config.py` is `pg2lake config`. |
| `connection/duck.py` | DuckDB connections with the source attached as `src`, and extension loading. |
| `connection/connections.py` | The saved list of connections, `pg2lake-data/connections.json`, without passwords. |
| `sources/` | One folder per database kind, dispatched by `Settings.kind`; the files beside them are shared. `postgres/source.py`: psycopg connections, read-only, with a statement timeout. `mysql/source.py`: introspection through DuckDB's `mysql` extension. |
| `sources/connection_check.py`, `sources/network.py` | Tests a connection before it is saved, with the checks of replication for every table the user can read. `ui/parts/connection_test.py` shows the result in New connection. |
| `sources/query.py` | Behind the Tables page: row counts, first rows, and one query on the source and on copies, compared. |
| `sources/mysql/query.py` | A user's query on MySQL itself, and the same query in DuckDB's SQL. |
| `sources/mysql/row_values.py`, `json_binary.py` | Rows from MySQL's binlog as the values the first copy has. The extra `mysql` installs `mysql-replication`, which connects and splits the log; JSON, times, sets and text are read by our own code, because the library changes some of them. |
| `sources/mysql/replication.py` | The connection to MySQL for replication, and what `check` needs there: the settings of the binlog, how long it is kept, rights, and per table its key, engine, types and cascading foreign keys. Changes nothing. `REPORT` is the issue with the problems per version |
| `sources/mysql/log.py` | What `sources/logs.py` asks for, for MySQL. The first copy and the place in the binlog that belongs to it: the tables are locked for a few milliseconds while the snapshot is opened. Sets the isolation level itself. Reading goes through the saved log, never MySQL itself. `verify` at one moment is missing |
| `sources/mysql/binlog.py` | MySQL's binlog as the server sends it: places in it, asking for it, and what has to be known about an event to decide whether it is kept. |
| `sources/mysql/collector.py` | Saves the changes of the replicated tables as soon as MySQL logs them, because MySQL deletes its log by age. Finds every gap, connects again by itself, keeps to a disk limit, and says what the user should know. `cdc run` keeps one going all the time, also after applying failed; other commands start one if none is running |
| `sources/mysql/spool.py` | The files the log is saved in until it is applied (`warehouse/cdc-spool/`), and where to go on after a crash |
| `sources/mysql/cascades.py` | Which foreign keys change child tables without a trace in MySQL's log, and which logged changes set them off |
| `sources/mysql/hidden.py` | Sessions that turn MySQL's logging off (`sql_log_bin = 0`): the check at setup, and the look every second while replication runs, or every 5 minutes for a login that may have only few connections |
| `sources/mysql/messages.py` | The saved log as the messages of `sources/changes.py` |
| `sources/mysql/statements.py` | What an SQL statement in the log does to the replicated tables: nothing, `TRUNCATE`, or something that stops replication |
| `storage/folders.py` | Checks for folders a user chooses. |
| `storage/s3_login.py` | Which S3 login is used, and choosing another: shared by the interface and `pg2lake s3 login`. |
| `storage/aws_logins.py` | The AWS logins in `~/.aws`, and signing in through the browser. |
| `storage/s3.py` | Files in S3: login, list, upload, copy, delete, and letting DuckDB read. |
| `storage/disk_space.py` | How much room the disks have, what replication leaves free, and whether an error means a full disk. |
| `storage/transfer.py` | Copies files between folders on this computer and in S3. |
| `storage/iceberg_files.py` | An Iceberg table's files, on this computer or in S3: reading, listing and deleting them. |
| `storage/s3_copies.py` | Converted copies in S3: putting a new one in place safely, and reading it. |
| `copies/disk_use.py` | Disk use and number of files per format, next to Postgres. |
| `copies/export.py` | Source table → one format: builds the source query (partition helper column, `ORDER BY`), writes, measures, records in the catalog. |
| `copies/layout.py` | The layout a conversion uses: what the user chose, else the doctor's repaired one, else the default. |
| `copies/formats.py` | One writer per file format, atomic writes, data vs metadata measurement, how DuckDB reads each format. See [formats.md](formats.md). |
| `copies/catalog.py` | The pg2lake catalog (`warehouse/pg2lake.db`): every conversion and registration, with what it cost. |
| `copies/lakehouse.py` | Iceberg: PyIceberg catalog, `register_table` (add_files), and `connect_all`, DuckDB's view of every copy. |
| `copies/date_limits.py` | Lets Iceberg and Delta hold infinite dates, and years outside 1 to 9999. |
| `copies/tableformats.py` | Register the Parquet copy as Iceberg or Delta; `status()` decides whether a registered table is still safe to query. |
| `copies/destination.py` | Where converted copies go: the chosen folder, on this computer or in S3, or `out/`. |
| `copies/details.py` | One table's copies for the Tables page: where they are, first rows, download. |
| `verify/rowcheck.py` | Row-by-row check of a copy against its source, in DuckDB. |
| `verify/fingerprint.py` | A hash over all rows of a table. `convert` saves it, so `verify` can tell a damaged copy from a source that changed. |
| `verify/checks.py`, `ui/views/verify.py` | Saved results of `verify`; and the Verify page, which shows them and checks again. |
| `query/engines.py` | Query engines: DuckDB, ClickHouse, Spark. See [engines.md](engines.md). |
| `query/compare.py` | Running on Postgres and DuckDB, timing, result comparison, totals per column. See [verification.md](verification.md). |
| `query/infinite.py` | Tells infinite dates from 9999-12-31 in DuckDB's results. |
| `query/runner.py` | One query on Postgres + every engine × target: the comparison behind `pg2lake query` and the Query tab. |
| `query/presets.py` | Example queries (TPC-H Q1, Q6, a join, a point lookup, ...). |
| `doctor/health.py` | Iceberg table health score from metadata only ([doctor.md](doctor.md)). |
| `doctor/maintenance.py` | `doctor --apply`: plan, rewrite / expire / remove orphans, fingerprint before and after, rollback. See [verification.md](verification.md). |
| `connection/workspaces.py` | The folder each replication works in, and the name of its copies (`iceberg@backup`). |
| `cdc/out_of_date.py` | Which copies may be out of date because the source changed rows without logging it, when they may be copied again, and what the user is told. |
| `cdc/replications.py` | Every replication of a connection, with its status. |
| `cdc/recovery.py` | Which replications ended with the computer or by a crash, and going on with one if no change was lost. |
| `cdc/` | Change data capture from Postgres's log to Iceberg. See [cdc.md](cdc.md). |
| `sources/logs.py`, `sources/changes.py`, `sources/postgres/log.py` | What replication needs from a source's log, and Postgres's version of it. See [below](#one-interface-to-a-sources-log). |
| `cli/main.py` | The `pg2lake` command: puts the commands together, runs one, turns errors into one line. |
| `cli/convert.py`, `cli/verify.py`, `cli/overview.py`, `cli/doctor.py`, `cli/query.py`, `cli/bench.py`, `cli/config.py`, `cli/ui.py` | The commands: a `cmd_*` function each, and their options in `add_commands()`. |
| `cli/cdc.py`, `cli/cdc_actions.py` | The options of `pg2lake cdc`, and one function per action. |
| `cli/common.py` | The running command's settings, and options that several commands share. |
| `ui/app.py` | The Streamlit interface: the logo, the menu, and what each page gets. |
| `ui/parts/state.py` | What the pages know about the open connection: its tables, the engines, and the copies they can read. |
| `ui/views/overview.py`, `ui/views/storage.py`, `ui/views/doctor.py`, `ui/views/query.py`, `ui/views/benchmark.py` | One page each, with that name. |
| `ui/views/home.py` | Its home page: the connections, and making, opening, archiving and removing one. |
| `ui/views/recovery.py` | On the home page: interrupted replications, their passwords, and what became of each. |
| `ui/views/paused.py` | On the home page: the reminder of replications that don't run. |
| `ui/views/replication_stop.py` | The question what happens to new changes when a schedule is stopped, ending a replication, and the reminder on its page. |
| `ui/views/replication.py`, `replication_setup.py`, `replication_move.py` | Its Replication page: the list, and one replication's status, schedule and log; the setup steps; and moving to another folder. |
| `ui/parts/source_box.py` | The "Source" box on Overview and Verify, which also switches to another connection. |
| `ui/parts/copied_again.py` | Which tables were copied again as a whole, so that the lists of changes aren't complete for them. |
| `ui/parts/replication_picker.py` | The "Replication" field of the History, Snapshots and Changes pages. |
| `ui/views/tables.py`, `ui/views/table_query.py` | Its Tables page: every table, one table's columns, rows and copies, one copy's details; and the query field with the comparison. |
| `ui/views/history.py` | Its History page: the change log as a timeline, with filters. |
| `ui/views/snapshots.py` | Its Snapshots page: the list, and one snapshot's details. |
| `ui/views/changes.py`, `ui/views/change_list.py`, `ui/views/change_details.py` | Its Changes page: the summary, the list with filters, and one change. |
| `ui/views/convert.py`, `ui/views/convert_form.py` | Its Convert page: the copies per format and registering them; and the form that makes new ones. |
| `ui/parts/s3_login.py` | The "S3 login" section of every page that uses S3. |
| `ui/parts/folder_picker.py` | A folder field with a "Browse" button. |
| `ui/parts/missing_tables.py` | What pages show when the disk with a table's files isn't connected. |
| `ui/parts/places.py` | Which copies are in S3, and what is chosen when a page opens: the copies on this computer. |
| `ui/parts/roadmap.py` | What each page shows as "Coming soon". Keep in step with PROJECT.md, section 16. |
| `ui/parts/charts.py` | The chart colours, the same on every page. |
| `ui/parts/utils.py`, `formatting.py` | Helpers shared by the pages; times, durations and counts as text, also for the command line. |

### S3 only when asked

The DuckDB engine lists the copies in S3 from the records on this computer (`Engine.in_s3`) and opens one when a query names it
(`open_copies`). `waiting` holds those not opened yet. A page may not contact S3 before the user opens or chooses something
there: `test_no_page_uses_s3_before_it_is_asked_to` opens every page and fails if one does.

### One workspace per replication

Everything in `cdc/` works on `settings.warehouse`. The first replication, `main`, uses the project's; every other one gets the
project's settings with `warehouse/cdc-replications/<name>/` as its warehouse, and so has its own catalog, records, locks and
change log without any code in `cdc/` knowing about the others. `workspaces.every(settings)` lists them, and code that reads
Iceberg copies goes through `lakehouse.every_version`, or it only sees the first.

### One interface to a source's log

Replication reaches the source only through the module that `sources/logs.py` picks for `Settings.kind`; its docstring lists what such
a module provides. Changes arrive as the messages of `sources/changes.py`, and positions are whole numbers that only the module
turns into text. There are two: `sources/postgres/log.py`, on top of `replication.py` (SQL) and `pgoutput.py` (message format), and
`sources/mysql/log.py`, on top of `collector.py` (saves the log here) and `messages.py` (turns it into messages). `tests/test_cdc_logs.py` fails if other code reaches into the folder of one source. 
The Replication page is the same for every kind of source: where they differ, it shows the words of the module's `TEXTS`, and asks for settings by
`SAVES_LOG` and `LOGS_ALL_CHANGES`, never by the name of the kind. The same goes for Snapshots, History and Changes. A log module's `decode` reads the stored
bytes of a change again, for its log entry.

### Interface pattern

Every page is built the same way. Use the shared helpers instead of drawing these again:

- **Numbers first**, at most four: `utils.figures`.
- **Lists are tables.** With something behind a row: `table_with_button`, labelled "Details" (or "Open", "See changes").
  With many columns: `table_with_more` shows the main ones and a "Show all columns" switch.
- **Details after a click**: the same page with a back button named after the list ("All tables", "All snapshots"), kept in
  `PAGE_VIEW_KEY`. Settings and background information go into closed expanders.
- Sections use `st.subheader`; times `formatting.local_time` or `time_ago`; errors `show_error`; chart colours `ui/parts/charts.py`.

## On disk

```
out/
  parquet/<table>/                     data_0.parquet ... (or __pg2lake_part=<value>/ folders when partitioned)
  parquet/<table>/_delta_log/          Delta's log, added by `register --as delta` (same Parquet files)
  orc/<table>/part-00000.orc ...
  avro/<table>/part-00000.avro ...
  vortex/<table>/part-00000-<id>.vortex ...
  arrow/<table>/part-00000.arrow ...
  lance/<table>.lance/                 data/, _versions/, _transactions/
warehouse/
  catalog.db                           Iceberg SQL catalog (PyIceberg, SQLite)
  pg2lake.db                           pg2lake catalog: conversions, registrations, saved checks
  <namespace>/<table>/metadata/        Iceberg metadata.json, manifest lists, manifests
```

Iceberg's metadata lives in the warehouse but points at the Parquet files in `out/parquet/`
using absolute `file://` paths. Nothing is copied when a table is registered.

## The pg2lake catalog

The two main SQLite tables in `warehouse/pg2lake.db` (`source`, `benchmarks` and `maintenance` are the others):

- **conversions**: one row per (table, format) written. It records the location, the layout options
  (target file size, sort, partitioning, and whether the layout comes from a repair), rows, data files and bytes, each file's size, metadata
  files and bytes, write seconds, and the Postgres size at the time. Old rows are kept, so history
  survives re-conversion. The *current* copy is the latest row whose folder still exists.
- **registrations**: one row per Iceberg or Delta registration. It records the id of the Parquet
  conversion whose files it points at, the metadata files and bytes, and the register time.

The UI and every command read this catalog. Nothing is inferred from folder names alone.

## Keys: engine × target

A **target** is a file format (`parquet`, `orc`, ...) or a table format (`iceberg`, `delta`). A
**key** names an engine and a target: `orc` is DuckDB on ORC, `clickhouse:orc` is ClickHouse on
the same files, and `spark:iceberg` is Spark on the Iceberg table. `runner.split_key` and
`make_key` convert between the two forms. DuckDB keys have no prefix, so the keys used before
engines existed still work.

Each engine makes plain table names (`lineitem`) resolve to one target's copy. That way, the
query text sent to Postgres runs unchanged everywhere:

| Engine | How a target is selected |
|---|---|
| DuckDB | a schema per target with a view per table; `SET search_path = '<target>'` |
| ClickHouse | a database per target with a view per table; `USE <target>` |
| Spark | temp views with the plain table names, re-pointed when the target changes |

## Safety rules that run through the code

- **Read-only queries.** `check_sql` lets only one `SELECT` / `WITH` statement through, and the
  Postgres session is read-only on top of that.
- **Atomic writes.** Every conversion is written to a hidden temporary folder and swapped in only
  when complete, so a failed write never leaves a half-written copy.
- **No stale tables.** Iceberg and Delta record each file's size. A registered table whose files
  are gone or resized (`broken`), or that points at an older Parquet conversion (`stale`), is
  left out of every engine and reported. DuckDB's COPY reuses file names, so checking that the
  files exist is not enough.
- **Exact numbers.** Integers and decimals are compared exactly. See [verification.md](verification.md).
