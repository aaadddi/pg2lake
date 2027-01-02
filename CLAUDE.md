# pg2lake: project context

## Why this exists
Analytics on a production Postgres is slow and loads the database the app depends on. Copying tables into open lakehouse
formats fixes that, but only if the copy is provably identical and its files are laid out well. pg2lake does the copy,
proves it matches, keeps the table healthy, and measures what each format and engine costs.

## What it is
Postgres → Parquet → Iceberg, with layout done right, a proof the copy is identical, and a comparison UI.
Plain Postgres→Iceberg export is a crowded space (pg_lake, pg_parquet, Estuary, Supermetal), so the differentiators are:
1. **Healthy layout at write time**: target file size, partitioning, sorting.
2. **Table maintenance**: table health score + recommended fixes. This is the part with possible real users
   (teams self-managing Iceberg); the pipeline + UI are the demo harness that creates realistic tables and shows impact.
3. **Numbers**: naive export vs pg2lake export, Postgres vs lakehouse.

## Current state (v0.1, working)
- `pg2lake export | register | sync | verify | tables | ui` (see docs/commands.md)
- export: DuckDB postgres extension, `COPY ... (FILE_SIZE_BYTES, PARTITION_BY helper column __pg2lake_part)`
- register: PyIceberg `add_files` (metadata only), SQLite catalog in `./warehouse`, namespace = Postgres schema
- query: DuckDB views named like the Postgres tables over `iceberg_scan(metadata.json)`, so identical SQL runs on both
- verify: every row hashed in DuckDB on both sides (`verify/rowcheck.py`; any source kind) + totals per engine vs Postgres's own:
  count + per-column sum/min/max/length/non-null; integers & decimals compared **exactly**
  (a float tolerance once hid a +1 change in a 22-billion sum)
- table maintenance (`src/pg2lake/maintenance/health.py`): `gather()` reads Iceberg metadata only → `diagnose()` (pure) scores 6 weighted checks
  (small files 30, deletes 20, sort 20, partitions 15, snapshots 10, manifests 5) → 0–100 + recommendations.
  Tests in `tests/test_health.py` (`uv run pytest`); bounds cross-checked against Parquet footers via DuckDB.
- Phase 1 done: `pg2lake convert --formats all` writes Parquet/ORC/Avro/Vortex/Lance/Arrow IPC to `out/<format>/<table>`
  (Parquet moved from `out/<table>`), recorded in `warehouse/pg2lake.db` (`copies/catalog.py`); `lakehouse.connect_all()` gives one
  DuckDB connection with a schema per target (`orc.lineitem`, `iceberg.lineitem`, ...), switch with `SET search_path`.
  Known type changes live in `formats.TYPE_CHANGES`; `tests/test_formats.py` round-trips every format exactly.
- Phase 2 (UI part) done: `runner.run_all()` runs a query on Postgres + chosen targets (warm-up run kept apart as
  `RunResult.cold`, then N runs → median/min/p95, match vs Postgres). UI tabs: Query (all targets), Formats (convert,
  catalog, verify), Iceberg layout. Writes are atomic (temp folder, swapped in on success). `pg2lake query` (CLI twin of the
  Query tab; `--format markdown|json|csv`, exit 1 on mismatch). Phase 2 complete.
- Phase 3 done: `copies/tableformats.py` registers the Parquet copy as Iceberg (add_files) and Delta (delta-rs in-place
  convert, `_delta_log/` inside the Parquet folder), both on the same files; Lance is its own table format.
  `status()` = ok / not registered / stale (registered on an older Parquet conversion) / broken (files gone or
  resized); broken/stale tables are left out of `connect_all`. Registrations are in `warehouse/pg2lake.db`.
- Phase 4 done: `query/engines.py` has a DuckDB engine (`connect_all`) and a ClickHouse engine (chDB, embedded): a database
  per target with views over `file(...)` / `icebergLocal(...)`. Runner keys are `parquet` (DuckDB) or
  `clickhouse:parquet`; `unsupported_keys` lists pairs an engine can't read (ClickHouse: Lance, Vortex, Delta).
  `pg2lake query/verify --engines`, UI Engines picker, chart coloured by engine. Tests in `tests/test_engines.py`.
- Phase 5 done: `SparkEngine` = Spark 4.1 in Docker (`docker compose up -d spark`, container `pg2lake-spark`),
  reached over Spark Connect (`pyspark-client`, no Java on host). Offered only when port 15002 answers. Reads
  Parquet/ORC/Avro/Iceberg (metadata.json path)/Delta; temp views with the plain table names are re-pointed per target.
  Tests in `tests/test_spark.py` skip when the container is down.
- Phase 6 done: `query/benchmark.py` runs every preset × engine × target (`runner.run_all` per query) and collects storage
  (catalog conversions + Iceberg/Delta metadata) and environment; saved as JSON in `pg2lake.db` table `benchmarks`.
  `pg2lake bench` exports to `benchmarks/<timestamp>/`; the UI Compare tab shows storage charts, a heatmap, and downloads.
- Phase 7 done: small-files check also counts files that exist only because partitions are tiny (84 one-per-month
  files: 90 → 60). `maintenance/repair.py` = `plan()` (pure, `--dry-run`) + `apply()`: rewrite (scan with deletes applied,
  sort, one transaction: coarser spec + sort order + properties + overwrite), expire, remove orphans in the table's own
  `data/` and `metadata/` only. Fingerprint before/after; on difference, drop + `register_table(old metadata.json)`.
  Results in `pg2lake.db` table `maintenance`. Re-register deletes `data/`. UI Table maintenance page (replaced Iceberg layout).
  SF1 result: 60 → 100, 84 → 7 files, but local queries not faster (honest; small files hurt on object storage).
- Phase 8 done (2026-12-16, new direction: a pip library for anyone's Postgres): `api.py` (`pg2lake.connect()` → `Lake`),
  `config.make_settings(url, password, schema, home)`, `--url/-W/--schema/--home` on every command, UI connection form
  (session only). Each database gets `pg2lake-data/<slug>/`; the local Docker Postgres keeps `./out` + `./warehouse`.
  `catalog.claim` stops two databases sharing a folder. `copies/disk_use.py` + Storage tab: size and file counts. UI tabs: Query,
  Storage, Benchmark (was Compare), Convert (was Formats), Table maintenance. Optional packages are extras: import them lazily.
- UI (2026-12-18): sidebar navigation (`st.navigation`/`st.Page`, position sidebar) replaced the top `st.tabs`; the
  connection form moved out of a sidebar expander into its own full-page **Connectors** tab (status + reload stay as
  a condensed line in the sidebar, visible on every page). Connectors also shows placeholder cards for sources not
  built yet (Snowflake, BigQuery, Oracle, MongoDB). Branding: only the name pg2lake; a plain grey logo, a database holding a lake
  (`ui/assets/logo.svg`, `logo_icon.svg`, and `_dark`). The user wants it simple: white, soft greys and one
  muted blue on the website, no gradients, no stark black and white. `st.logo` takes pixel ints.
- MySQL connector (2026-12-18): `sources/` package (`postgres.py` moved from the old `pg.py`, `mysql.py` new) -
  one module per kind, dispatched by the new `Settings.kind`; `copies/export.py`/`query/presets.py`/the CLI/UI go through
  `sources.*`, never a kind directly. `Settings.pg_dsn`/`pg_schema` renamed to `dsn`/`schema` (generic across
  kinds) in the same pass. MySQL needs **no new pip dependency**: DuckDB's `mysql_scanner`, once attached with
  no database named in the DSN, exposes every MySQL database as a schema (`src.<db>.<table>`, same shape as
  Postgres's `src.<schema>.<table>`) and its own `information_schema` through the attachment, so introspection
  (list_tables/columns/table_stats) runs through DuckDB too, not a second native client. Scope boundary, and it's
  real: Convert/Register/Verify/Storage/the catalog work for either kind; Query/Benchmark (`query/compare.py`) still
  only run live SQL against Postgres (`compare.LIVE_QUERY_KINDS`) - running arbitrary user SQL against a
  different dialect isn't a connector problem, it's a much bigger one. Oracle (no DuckDB scanner; would need
  python-oracledb + Instant Client) and MongoDB (schemaless; needs document-sampling schema inference) are
  genuinely different pipelines, not more `sources/*.py` modules - left as "coming soon" under New connection.
- CDC v1 (2026-12-23): `src/pg2lake/cdc/` (`main.py` CDC class, `postgres.py`, `pgoutput.py`, `batch.py`, `iceberg.py`,
  `state.py`), `pg2lake cdc check|init|run|status|snapshot|history|changes|set|drop`, `lake.cdc()`. Postgres → Iceberg on local disk. Slot first, then
  the snapshot at the slot's position (`SET TRANSACTION SNAPSHOT` through `postgres_query`), then peek WAL → fold per key →
  copy-on-write commit that stores the LSN as a table property → confirm the slot. UI: `ui/views/replication.py` (Replication
  page: setup steps, then status); the UI never runs the loop inside itself. Engines rebuild when `lakehouse.versions()` changes.
  See `docs/cdc.md`.
- UI home page (2026-12-23), replaces the Connectors page above: `ui/views/home.py` lists connections; New connection = pick a
  type, then details. Opening one sets `st.session_state.settings`; only then does `ui/app.py` build the pages (Overview,
  Convert, Replication, Query, Benchmark, Storage, Table maintenance; the live-SQL ones only for `LIVE_QUERY_KINDS`).
  `connection/connections.py` saves the list in `pg2lake-data/connections.json`, never a password. Tests: `tests/test_app_home.py`.
- UI Tables page (2026-12-24): `copies/details.py` lists a table's copies with path, preview and download. Read copies by their full
  name (`iceberg."t"`).
  No warning banners for stale copies: a short status on the Overview, the explanation and Update button on Tables.
- One UI pattern for every page (2026-12-24, the user asked for it): numbers first, lists as tables, details after a click.
  See "Interface pattern" in `docs/architecture.md`; use `ui/parts/utils.py` (`figures`, `table_with_button`, `table_with_more`) and `ui/parts/charts.py`.
- Snapshot history + change log (2026-12-24): `cdc/history.py` (records), `change_log.py` (Parquet in `warehouse/cdc-log/`:
  before/after, commit time, xid, LSN, raw pgoutput message), `versions.py` (Iceberg tags keep manual snapshots; every
  expiry must skip `refs`, PyIceberg raises on tagged ones), `recorder.py` (crash repair by table LSN), `background.py`
  (schedule as its own process, started from the UI, stopped through a flag file). UI: `ui/views/snapshots.py`, `ui/views/changes.py`,
  `ui/views/replication_setup.py`, `ui/parts/roadmap.py` ("Coming soon" per page; Postgres-only pages say so for MySQL). CLI: `cli/cdc.py`, `cli/cdc_actions.py`.
- CDC without a primary key (2026-12-24): users can't be asked to change their schema. `keys[t] == []` means whole rows:
  `batch.row_counts` (row → copies added/removed) and `iceberg._rewrite_whole_rows`. Setup sets `REPLICA IDENTITY FULL`
  *before* publishing (else the app's updates fail) and `_undo` restores it after. Tests: `tests/test_cdc_no_key.py`.
- CDC tables can live in any local folder (`Pipeline.folder`, `cdc/destination.py`): never assume `warehouse/<ns>/<table>`,
  use the table's own location. `lakehouse.missing_tables` finds those whose disk is away; `ui/app.py` `make_page` explains it.
- Converted copies can live in any folder too (`copies/destination.py`, `options["folder"]`): use `Conversion.location`, never
  `out_dir`. `formats.write` deletes its target, so `check_unused` must run first. `storage/folders.py` has the shared path checks.
- Tested on Postgres 16, TPC-H SF 0.1: lakehouse ~7× smaller, analytics 3–8× faster, indexed point lookup Postgres ~70× faster

Design docs live in `docs/` (architecture, formats, engines, verification); keep them in step with the code.
`docs/PROJECT.md` is the overview and holds the numbered known-issues list (K1...): update it when one is fixed or found.

- Parquet only (2027-01-02, issue 114): ORC, Avro, Vortex, Lance and Arrow IPC are gone; older entries here still name them. `formats.FORMATS` has one
  entry. `copies/dropped.py` deletes the copies earlier versions made: local ones when a project is opened (`Lake`, `cli.common.get_settings`, `state.load`),
  those in S3 after the user used S3 (`clean_s3`). Only files with the recorded ending and size. Every query on `conversions` needs `catalog.KNOWN`, or old
  records show up. Saved benchmarks still name those formats: `formats.DROPPED` has their labels. Tests: `tests/test_dropped_formats.py`.

- Settings file (2026-12-25): `connection/config_file.py` reads `pg2lake.toml` (ignored by Git; `pg2lake config --init`). Order: options,
  `PG2LAKE_*`, file. No login or address of a database in the code: new secrets (S3, Snowflake) go in the file too. Its password
  is only used with its own `url`. The tests point `PG2LAKE_CONFIG` at an empty file (`tests/conftest.py`).

- S3 copies (2026-12-25): `storage/s3.py` (pyarrow client, `config.s3_login()`: `AWS_*`, then `[s3]` in pg2lake.toml, then the `aws` tool, then AWS's own chain) and
  `storage/s3_copies.py`. `Conversion.location` is then the text `s3://...`: never `Path()` it (it becomes `s3:/`), test `catalog.is_s3` first.
  Its files are in `options["files"]`. Only DuckDB reads them (`Engine.skipped` holds why the others don't); no
  Delta there yet. Tests: `tests/test_s3.py` with `PG2LAKE_TEST_S3`.
- CDC to S3 (2026-12-25): `cdc init --folder s3://...`. `storage/iceberg_files.py` is the only way to an Iceberg table's files (`TableIO`,
  `plain`, `let_read`, `sizes`, `listing`): never strip `file://` by hand. Catalog, plan and change log stay in `warehouse/`, so a
  commit is one local step. S3 trouble is `s3.explain(error)` → `S3Unavailable`, which `start()` retries. Defaults per place are in
  `cdc.main.DESTINATIONS`. `drop` must work while S3 is away. Tests: `tests/test_cdc_s3.py`; all CDC tests with `PG2LAKE_TEST_CDC_S3=1`.

- Tables, History, archive (2026-12-26): New connection is an `st.dialog` driven by `home_view`; `Connection.archived`. The Tables
  page queries any source kind through `sources/query.py` (MySQL: `sources/mysql/query.py`, sent to the server as written, attached
  *with* a database so names resolve). Kept apart from `compare.LIVE_QUERY_KINDS`: Query and Benchmark stay Postgres only.
  `_same_form` puts source values in the form copies hold: a new type needs a case in `tests/test_source_query.py`.
  `ui/views/history.py` reads the same change log as Changes. A test's `press` needs new modules listed in `tests/conftest.py`.

- Same-moment verify (2026-12-26): `cdc/moment.py`. A temporary slot gives (position, snapshot), `CDC.catch_up(position)` applies
  exactly that far, engines get the version through `Engine.show_version`. `VerifyResult.status`: matched, different, failed, waiting
  (exit code 3). Never compare a replicated table with the live source. `state.reading()` keeps clean-up away from versions being read:
  anything new that deletes a table's files must ask `state.being_read`. An open `Lake` reopens its engines when a copy changes.
  A test with an open write transaction holds up slots of tests running at the same time on that server.

- Saved checks (2026-12-26): `runner.verify_all` saves each result through `verify/checks.py` (table `checks` in pg2lake.db). `message` is
  saved, `example` (real rows) never. `ui/views/verify.py` is the Verify page; the Convert page only links to it. `checks.newest` drops a
  result older than its copy.

- TPC-H test data (2026-12-26): `scripts/load_tpch.py postgres|mysql|mariadb|mongodb --host ...`, extra `mongodb` (pymongo), only
  for this script. Above scale 1 it loads in parts (`dbgen(children, step)`, as Parquet files), for the cloud test in
  `docs/design-cloud-test.md` (issue 77). Tests: `tests/test_load_tpch.py`, also with `PG2LAKE_TEST_MONGODB`.
- Test data by questions (2026-12-30): `scripts/load_tpch_cli.py` only asks (Docker, a server, or pg2lake's own settings and saved
  connections; every answer is also an option) and hands over to `load_tpch.run` and `test_database.up`. A complete address goes in
  `a.dsn`, so TLS options survive. No MongoDB until it is a source. Tests: `tests/test_load_tpch_cli.py`.

- Copy fingerprints (2026-12-26): `fingerprint.Tap` hashes the rows inside the query that writes a copy, saved in
  `Conversion.options["fingerprint"]`. When a copy differs, `rowcheck._what_changed` compares it with that: `outdated` (exit
  code 4) or `different`. Never hash the source in a second read. Tests: `tests/test_fingerprint.py`.

- Infinite dates (2027-01-02, issue 114): also years outside 1 to 9999, which Python can't hold. `copies/date_limits.py` leaves out a column's
  min/max where PyIceberg or delta-rs would fail: write Iceberg files through it. Postgres's text goes through `sources/postgres/dates.py`,
  because DuckDB reads `0044-03-15 00:00:00 BC` as AD without an error. DuckDB gives Python 9999-12-31 for `infinity`: results go through
  `query/infinite.py`. Tests: `tests/test_infinite_dates.py`.

- Newcomer set-up (2026-12-27): `scripts/test_database.py up [mysql]` starts a disposable database in Docker and fills it with
  `load_tpch.py`. README = pitch, feature lists, a guide that was run as written; everything longer is in `docs/`. When a feature
  is finished, move it between the README's lists. Open an Iceberg table a user named with `lakehouse.open_table` (clear error).

- CI (2026-12-27): `.github/workflows/tests.yml` runs all tests; its servers are in `tests/services/`. `PG2LAKE_TEST_NO_SKIPS=1` makes a
  skipped test a failure, so a new test that needs a server needs that server there. `scripts/ci_summary.py` writes the summary on a
  run's page; the options of pytest are in `PYTEST_ADDOPTS` of the workflow (issue 120). `tests/parts.py` divides the tests over the jobs and has `rounds(full, short)`
  for long random tests: pull requests do the short version, the run at night the full one. Main requires only the job "All tests". Tests share servers: only touch your own rows,
  slots and connections.

- Package folders (2026-12-26): `connection/`, `sources/`, `storage/` (where files live), `copies/`, `verify/`, `query/`, `maintenance/`,
  `cdc/`, `cli/`, `ui/` (`views/` = pages, `parts/` = shared pieces). Each `__init__.py` only describes its files: no imports there,
  because modules of different folders import each other. Put new code in the folder of its job, not at the top.
  `ui/app.py` is only the menu: a page is a `render()` in `ui/views/`, given the `State` of `ui/parts/state.py`. `cli/main.py` only
  runs commands: each file in `cli/` has its `cmd_*` functions and an `add_commands(sub)` with their options.

- S3 login (2026-12-27): `storage/s3_login.py` is shared by the UI (`ui/parts/s3_login.py`) and `pg2lake s3 login|status`. The choice is
  saved under `[s3]` in pg2lake.toml (`config_file.save_s3` edits only those lines): `profile`, or an access key. A chosen profile that
  has ended raises, it never falls back to another login. Tests: `tests/test_s3_login.py` with a fake `aws`.

- S3 only when asked (2026-12-27): no page may contact S3 until the user opens or chooses something there
  (`test_no_page_uses_s3_before_it_is_asked_to`). `DuckDBEngine.in_s3`/`waiting`/`open_copies` open S3 copies lazily; use `duck.open_copies` before
  reading `duck.con` directly. Lists use `ui/parts/places.py`; errors use `s3_login.show_s3_error`. `RowCheck(targets=)` opens only what is checked.

- Several replications (2026-12-27): `connection/workspaces.py`. "main" uses the project's `warehouse/`, every other one
  `warehouse/cdc-replications/<name>/` (own catalog.db, pg2lake.db, locks, log). `CDC(settings)` takes the *workspace*; pages and engines
  take the project. Targets `iceberg` and `iceberg@name`: test with `workspaces.is_iceberg`, read through `lakehouse.every_version`. Only
  the last removal restores REPLICA IDENTITY. UI: `replication_picker.choose`. Where a copy is: `details.locations`
  (never asks S3; saved with each check). `ui/parts/source_box.py` shows and switches the source. Tests: `tests/test_cdc_several.py`.

- Moving a replication (2026-12-28): `cdc/move.py`, `cdc move`, "Change destination". Copies the current version's data files under
  `state.reading`, builds a new table on them with `append_data_file` in a scratch catalog (`add_files` refuses files with field
  ids), then switches `iceberg_tables` for all tables in one SQLite transaction. `move_record.Move` is what `repair` (called by every
  run) finishes or undoes it from. An emptied table gets one zero-row file: PyIceberg's `inspect` fails without any manifest.

- One folder per source (2026-12-29, the user's rule): everything about one database is in `sources/<kind>/`; files directly in
  `sources/` are shared. `source.py` = connecting and tables, `log.py` = replication (Postgres: over `replication.py`, `pgoutput.py`).
  `sources/logs.py` = contract, `logs.of(settings)` picks the module; `sources/changes.py` = neutral messages. `cdc/` never imports the
  folder of a source (`tests/test_cdc_logs.py`). Older entries here name the files' old places. The UI texts still say Postgres.

- MySQL's binlog (2026-12-29): `sources/mysql/row_values.py` + `json_binary.py` read rows as the first copy's values; the extra `mysql`
  pins `mysql-replication` exactly, because a private function of it is used. Not connected to `cdc/` yet. Tests: `tests/test_mysql_values.py`.
- MySQL's setup checks (2026-12-29): `sources/mysql/replication.py`, tests `tests/test_mysql_setup.py`. `Check.warning` = met, but the user should
  know. Problems per MySQL version are in issue 71 (`REPORT`, linked from the warnings): keep it in step with what the checks find.
- MySQL's first copy (2026-12-29): `sources/mysql/log.py`, tests `tests/test_mysql_first_copy.py` (they add it to `logs.LOGS`; add it for good once
  changes can be read). A MySQL server may be set to `READ COMMITTED`: any session that needs one moment must set `REPEATABLE READ` itself.
- MySQL's collector (2026-12-29): `sources/mysql/collector.py` + `binlog.py` + `spool.py`, tests `tests/test_mysql_collector.py`. It asks for the
  binlog itself: the library hides reconnects and doesn't give the original bytes. Where to go on is always the end of the last complete
  transaction on disk, never a number saved elsewhere. Positions are `file << 40 | offset`. Its messages never forecast when the disk is full or the log deleted (user's decision).
- MySQL replication (2026-12-29): `logs.LOGS["mysql"]`, `cdc init|run|...` from the CLI and Python. `messages.py` turns the spool into `changes.py` messages,
  `statements.py` says what an SQL statement does (unknown → stop). `CDC.start` holds `source.collecting()` all the time, `_run` starts one itself if
  none runs; `source.readable()` says how far can be read, which can be less than asked for. Tests: `tests/test_mysql_cdc.py`. `verify`: see 2026-12-30 below.
- Recovery after a restart (2026-12-30): `state.interrupted` = the `cdc-running` file is there, no stop was requested, nothing runs. SIGTERM is
  the system (`CDC.stop(by_system=True)`), SIGINT and the stop file are the user. `cdc/recovery.py` + `ui/views/recovery.py` (home page). Each log
  module has `check_restart`. Never copy tables again there. Starting at boot is #90, design first.
- Stopped replications (2027-01-01): `ui/views/replication_stop.py` (popup Pause/End, reminder) and `paused.py` (home page). The user's decision: ask, never delete
  a log by itself, because that ends the replication. `recovery.paused` = doesn't run and wasn't interrupted, without those that cron seems to run. What the source
  does meanwhile: `TEXTS.stopped` and `TEXTS.ends`. Tests: `tests/test_app_stop_replication.py`.
- Lessons from the review of 2026-12-30: a foreign key found missing is forgotten only one run later (it may have acted after the position that
  run goes up to). `spool.transactions` raises if the saved log ends before `until`: never confirm more than was read. How quotes in a
  statement are read depends on the session's `sql_mode` (`binlog.sql_mode`). Load the plan after taking the lock, not before.
  Names in statements are compared the way the server does (`p.any_case`), but DuckDB can't tell `Orders` from `orders` when it copies (issue 95).
  Every session of ours sets its own `sql_mode` and `sql_quote_show_create`, or foreign keys aren't found. `nan` passes `< 0`: check times with
  `0 <= x < math.inf`. `TableState.replacing` is a mark that the new rows' commit also saves in the table
  (`iceberg.last_replaced`): an empty table that stays empty gets no new version.
  Every saved file and END must continue where the last one ended, also when only reading. A position is saved before it is confirmed
  (`CDC._confirm`), and an older copy of the project (`ReadElsewhere`) must never be told to copy its tables again.
  `start()` begins saving the log with `state.lock` held, so the plan can't be replaced meanwhile. A new copy waits until the collector says
  that it follows the same foreign keys (`Status.rules`). A table's name can be part of another name or of a value: ask `statements.effect`.
  PyIceberg writes files in several threads and names none after an error: write through `iceberg_files.NewFiles`, which waits and deletes them.
- Foreign keys that change unlogged rows (2026-12-29, MySQL before 9.6): `sources/mysql/cascades.py` finds the rules and the logged parent changes, `messages.py`
  gives `changes.OutOfDate`, `cdc/out_of_date.py` keeps the marks in the plan, `CDC._copy_again` replaces the rows with `iceberg.replace_rows` (one commit, old
  versions stay). A mark is saved before its changes are applied. Parents that aren't replicated: the collector saves only a note (`binlog.NOTE`), never values
  (user's decision). Tests: `tests/test_mysql_cascades.py`; compare after every stop, because a later copy hides a missed mark.
- Replication page for every source (2026-12-30): the user wants one interface, so the same four numbers and sections for MySQL as for Postgres. Where they
  differ: `TEXTS` (`changes.LogTexts`), `SAVES_LOG`, `LOGS_ALL_CHANGES` of the log module; never `if kind ==`. `CDC.start_over` copies all tables again
  (`main.NeedsNewCopy`, its `reason` is saved in `last_error`); only after the user confirmed (`ui/views/replication_copy_again.py`). Tests:
  `tests/test_app_mysql_replication.py`, `tests/test_start_over.py`.
- Snapshots, History and Changes for every source (2026-12-30): a change's proof is decoded again from its stored bytes with `logs.get(kind).decode(raw,
  description, operation)`. MySQL's bytes of one row need `row_values.describe`, saved in the change log's column `description` (older files don't have it:
  read them through `change_log.FILES`). Rows that a foreign key changed are in no list: `ui/parts/copied_again.py` says so. Tests: `tests/test_app_mysql_history.py`.
- `verify` for replicated MySQL tables (2026-12-30): `changes.Present`. Postgres's snapshot has a name that others adopt; MySQL's is only in the DuckDB
  connection `Present.con`, so `RowCheck` opens the copies there, and nothing may use `con.cursor()` on it (another session shows live data: a real bug the
  tests found). The table is locked for ~1 ms: without a lock nearly every position was wrong. `Moment.unlogged` turns a difference into `outdated`.
  Tests: `tests/test_mysql_verify.py`.
- Sessions that hide changes (2026-12-31, issue 98): `sources/mysql/hidden.py`. `Watch` has its own thread and connection in the collector: open sessions every
  `Pipeline.watch_sessions_s` (1 s), statistics every 5 minutes. `hidden_at` is the key of the warning, so it must not move while a session stays open.
  `Performance_schema_digest_lost` never goes down: full statistics = the row without a digest. Never load-test MySQL with thousands of connections on
  the shared Docker: it ran out of memory and killed servers. Give such a server its own `--memory`.
  Its thread may never end by an error (`_note` tells it instead). A login with fewer than `CONNECTIONS` gets no connection of its own for this: the
  collector asks along on its own (`look_along`). Never mix MySQL's clock with ours: `hidden_seen` is MySQL's, all other times are ours.
  Watcher and collector can look at the same time: looks are numbered, and an older answer never replaces a newer one. Within a transaction only
  `_tell` saves the status (never `tick`, which makes half a transaction safe). Tests that need the statistics use `own_statistics` (a lock on the server).
- Plans of a newer version (2026-12-31): `state.load` leaves out unknown fields (`Pipeline.unknown`), `state.lock` and `state.save` raise `Newer`. So a new
  field needs a default, and everything that changes a replication must hold `state.lock`. `-k NAME` also matches file names: select one test with `file::test`.
- Ready-made publications (2026-12-31, issue 101): `init(publication=)`. `Pipeline.ready_made`. `Pipeline.published` has ids from Postgres's catalog, compared
  before and after every reading (`log._check_publication`), because a table taken out and put back leaves no trace in the log. pg2lake then never creates,
  changes or drops anything but the slot. `sources/postgres/checks.py`: checks in `changes.GROUPS`, and `setup_sql` for the administrator (`FULL` before
  publishing, in one transaction). The choice in the interface and the guide for users come next. Tests:
  `tests/test_cdc_ready_made.py`.
- Test connection (2026-12-31, issue 105): `sources/connection_check.py` runs a log module's `check` for all tables the user can read (`visible_tables`:
  `information_schema` hides the others in Postgres). MySQL's checks have the same groups now, and `Check.sql` is what its `setup_sql` collects. Missing
  rights for replication only warn there. In MySQL a refused login is `changes.LoginRefused`, not one of
  `CONNECTION_ERRORS`; in Postgres it is a `psycopg.OperationalError`, which is one. Tests: `tests/test_connection_check.py`.
- Amazon RDS (2027-01-01): `_Found.on_rds` chooses the advice, because RDS refuses `ALTER SYSTEM`; `setup_sql` then leaves it out. `Report.empty`: no tables
  is not an error. Guide for users: `website/docs/amazon-rds.md`, whose last section says what was really tried: keep it true.
- Table ids (2026-12-31): `Pipeline.published` is saved for pg2lake's own publications too, because log messages and copies go by name and two
  tables can swap names. Older plans have none: `log._find_ids` takes them from the publication's entries, which are in the plan's order and
  written by the transaction that made the publication (`xmin`). Tests: the last part of `tests/test_cdc_postgres.py`.
- Repairs survive a refresh (2027-01-02, K5): `copies/layout.py` `choose` gives a Parquet conversion the repaired layout, read from the Iceberg
  table (`tableformats.repaired_table`), later from the mark `REPAIRED` in `Conversion.options`. Choosing partitions or sorting replaces it
  completely. `export_table` registers again what was registered (`registered`, `not_registered`, `left_as_is` in its result): a caller that
  registers too must skip those. `register` keeps a repaired table (`Registration.kept`) without `replace`. Never act on an Iceberg table
  because of its name: replication may have made it (`_registered_iceberg`). On S3 a repair did make queries faster: `docs/maintenance.md`.
- Table maintenance (2027-01-02, issue 116) is the new name of "the doctor", in this file too. Where the old name still works, until the first release
  on PyPI: `OLD_NAME` in `cli/maintenance.py` (note on stderr), `Lake.doctor`, `PAGE_PATHS` in `ui/app.py`, `RENAMED` in `website/build.py`.
  Tests: `tests/test_old_names.py`.
- Files that can be merged (2027-01-02, issue 116): `maintenance/mergeable.py`. The user's decisions: only small files that the plan really combines with
  others, one row per file, ordered by date, only on the page (not in the command). `inspect.files()` gives months, years and hours as numbers since 1970, days as
  dates, and after a change of partitioning the old fields too, as None. Tests: `tests/test_mergeable.py`.
- A repair sorts by the sort key first, then by the partition's column (2027-01-02): PyIceberg divides rows over partitions itself and keeps
  their order, so sorting by the partition's column first only scatters the key. A refresh (`export.source_query`) sorts by the key alone.
- Full disk (2027-01-02, issue 81): `storage/disk_space.py`. The user's decision: wait and retry, never expire a version before its retention, and
  leave 100 MB (`KEEP_FREE`), because clean-up writes metadata first. `CDC._make_room` runs before `collecting()`: MySQL's collector stops below 5 GB, and
  only the run can make room. `DiskFull` is retried like `S3Unavailable`. What writes much asks `disk_space.check` first. A lock must work at 0 bytes free
  (journal in memory), and only SQLite's BUSY is `Busy`. Tests: `tests/test_cdc_full_disk.py` with `tests/small_disk.py`; a real small disk: `hdiutil`.
- Problems and later plans are GitHub issues on `aaadddi/pg2lake` (since 2026-12-29); K numbers are in their titles.

## Gotchas learned
- `mysql-replication` 1.0.17: negative `TIME`s with fractions are wrong, a JSON null equals SQL NULL, and it says utf8 for a collation it
  doesn't know: use `collation_name`. MySQL before 9.6 doesn't log the child rows a cascading foreign key changes.
- DuckDB's `con.get_table_names` binds the query and refuses `JOIN ... USING`: use `json_serialize_sql` to find a query's tables.
- A Streamlit form with `clear_on_submit` keeps its values if the page calls `st.rerun()`: empty a secret in the button's `on_click`.
- Tests connect to `127.0.0.1`, not `localhost`: that tries `::1` first, and on a port macOS also gives to outgoing connections (49152
  and up, e.g. 55433) an attempt can connect to itself: "invalid response to SSL negotiation", a few times in a million.
- Never name a folder `pages/` next to `ui/app.py`: Streamlit treats its files as pages of its own.
- DuckDB's `mysql_query` can't be interrupted while MySQL works: the time limit is a `MAX_EXECUTION_TIME` hint (MariaDB ignores it).
- CDC values arrive as Postgres text and must equal what DuckDB's scanner stored: `char(n)` is trimmed, `inet` gets `/32`,
  arrays become JSON. A new type goes into `sources/postgres/replication.py` `CONVERTERS` only with a case in `tests/test_cdc_postgres.py`.
- Streamlit reloads edited modules in the running UI, so process-wide objects can't live in a module global: the chDB
  session is kept on the `chdb` module. A keyless widget whose default is its own last value drops clicks: give it a key.
- DuckDB always searches `main` too, whatever `search_path` says: `connect_all` must never create a table's view there, or a
  format without that table reads another copy and shows a false match. `runner.missing_copies` marks such pairs "no copy".
- `st.column_config.ButtonColumn`: AppTest can't click it (use the `press` fixture in `tests/conftest.py`), and in a browser
  tool move the pointer over the button before clicking, or the first click is ignored.
- `st.metric` cuts long numbers off in narrow columns: `figures` uses boxes as wide as their content that wrap.
- Altair bars with `x`/`x2` times and a quantitative `y` need `mark_bar(orient="vertical")`, and times as epoch ms.
- `TRUNCATE` of one partition isn't replicated with `publish_via_partition_root`: why CDC refuses partitioned tables.
- MySQL/MariaDB binaries renamed `mysql`→`mariadb`, `mysqladmin`→`mariadb-admin` in newer MariaDB images (11+):
  `docker exec` with the old names fails with "executable file not found".
- DuckDB `mysql_scanner`: `ATTACH '...' AS src (TYPE mysql)` with **no database in the DSN** attaches the whole
  server, so every MySQL database shows up as a DuckDB schema (`src.<db>.<table>`) - verified against a live
  MariaDB container, not assumed. `src.information_schema.tables/columns` works through the attachment (no
  separate native client needed), but a nested path like `src.shop.information_schema` doesn't: DuckDB catalogs
  don't support nested schemas, query `src.information_schema` directly instead.
- DuckDB's MySQL reader: only double quotes work in its connection string, and a `?` anywhere starts URL options, so the
  login goes in a temporary secret (`sources/mysql/source.py` `attach`). It checks the server's certificate only when both
  `ssl_ca` and `ssl_mode` are given, and never the host name (tested 2026-12-25). Tested on
  MySQL 8.4 and MariaDB 11. Its defaults change values (`TINYINT(1)` → boolean, `TIMESTAMP` in the server's zone) and
  `verify` can't see it, because it reads through the same settings: `_READER_SETTINGS` turns them off, with
  `SET GLOBAL`, because `con.cursor()` doesn't inherit a plain `SET`.
- Iceberg file paths: use `f"file://{path}"`, not `Path.as_uri()` (`=` gets encoded to `%3D` and PyIceberg can't open it).
- Postgres `DATE_TRUNC` on a date returns timestamptz; presets cast to `DATE` so results match DuckDB.
- Monthly partitioning on small data → many sub-MB files. Prefer `--transform year` at SF ≤ 1.
- DuckDB 2.0: an unfinished result (`fetchone`/`fetchmany`) blocks the next statement on that connection: use
  `fetchall()` or `result.abort()`. Relations have no `fetchone()`. Use `con.sql(q).to_arrow_reader(n)` for batches.
- DuckDB COPY reuses file names (`data_0.parquet`), so "files exist" is not enough to trust old table metadata:
  compare sizes and the conversion id.
- delta-rs `convert_to_deltalake` wants `deltalake.Schema`, not a pyarrow schema, and records no min/max for strings.
- Delta exposes hive partition folders as a column: views do `SELECT * EXCLUDE (__pg2lake_part)`.
- Delta checkpoints are `.parquet` inside `_delta_log/`: use `formats.parquet_files()`, never a bare `**/*.parquet` glob.
- chDB: one embedded server per process, bound to the first session's path, so all ClickHouse engines share one
  session (`engines._ch_session`) and drop/recreate their databases. `icebergLocal` only reads paths inside the
  process's *current* directory (user_files_path is ignored), so chDB calls run under `_fs_root()` (chdir "/");
  `config._START_DIR` keeps settings from following that. Use `ArrowStream` output, not `Arrow` (that's the IPC file format).
- ClickHouse picks the Iceberg metadata.json by version number, so `register_table` deletes the dropped table's
  metadata folder (otherwise two `00001-*.metadata.json` clash), and views pin `iceberg_snapshot_id`.
- ClickHouse `file()` turns hive folders into a column: views use `use_hive_partitioning = 0` and a
  `__pg2lake_part=*/*.parquet` glob (which also skips `_delta_log/`).
- Spark container sees only this repo's `out/` + `warehouse/`, mounted at the same absolute paths (Iceberg stores
  absolute `file://` paths). Spark tests therefore write to `out/pg2lake-test-<pid>/`, not tmp, and delete it.
- Spark needs `spark.sql.ansi.doubleQuotedIdentifiers=true` for Postgres-style `"quoted"` identifiers, `AS alias`
  on subqueries, and its AVG(decimal) keeps only scale+4 (`compare.COMPUTED_DECIMAL_MIN_SCALE`).
- PyIceberg writes to partitioned tables with year/month/day transforms need the `pyiceberg-core` extra.
  `tbl.overwrite` makes two snapshots (delete + append). PyIceberg has no compaction API; expire_snapshots removes
  metadata only, never files, so orphan removal is ours.
- Spark only sees `out/`/`warehouse/` of this repo: `SparkEngine` checks `docker inspect` mounts and lists copies
  elsewhere (e.g. a `PG2LAKE_OUT` scratch home) as problems instead of failing at query time.
- Real schemas break what TPC-H doesn't: `export.portable_columns` casts uuid/enum/time/interval to text and arrays to
  JSON; `numeric` without precision is DOUBLE in DuckDB. All sessions run in UTC. ClickHouse `LENGTH` counts bytes: use
  `CHAR_LENGTH`. Postgres `SUM(real)` is single precision. Quote every identifier. Test with `PG2LAKE_TEST_PG` set.
- DuckDB's Postgres connection errors contain the whole DSN with password: `config.redact`. Never print `pg_dsn`.
- PyIceberg and the Iceberg spec have no JSON type, so `portable_columns` writes DuckDB's `JSON` as text. Postgres's and MySQL's json columns
  arrive as `VARCHAR`; Redshift's `SUPER` as `JSON`. Variant isn't an option yet: PyIceberg 0.12 can't write format version 3, and DuckDB's
  conversion to it changes long numbers and turns JSON null into NULL. Tests: `tests/test_json_columns.py`.
- `generate_iceberg.py` and `sql/pg_to_paraquet.sql` are early manual experiments, superseded by the CLI.

## Local setup
Postgres in Docker: container `pg`, password `pg`, port 5432, TPC-H loaded via `sql/01_load_tpch.sql`
(password from `PGPASSWORD`). `pg2lake.toml` in the repository root, not in Git, points at it.
Run: `uv sync`, `uv run pg2lake sync lineitem --partition-by l_shipdate --transform year --sort-by l_shipdate`,
`uv run pg2lake sync orders customer`, `uv run pg2lake ui`.

## Next (in order)
Scope agreed 2026-12-14, see **SCOPE.md**: convert Postgres tables to Parquet (the only file format since
2027-01-02), register them (one pg2lake catalog + Iceberg and Delta), run the same query on every format × engine (DuckDB, ClickHouse via chDB, Spark) with N runs → median/min/p95 and result match vs Postgres, and
record files/metadata/time metrics. Phases 1–8 and CDC v1 are done. Next: publish to PyPI
(licence needed), then CDC from MySQL and Google Cloud Storage. Later: naive-vs-smart export benchmark.

## Working style
- One clear job per file, shared helpers in their own files, a comment on every function, plain readable code.
- Validate claims with numbers; keep the honest counterexamples (Postgres wins point lookups).
- Every feature gets a check: fixtures with known answers, cross-check against PyIceberg/DuckDB metadata tables,
  results identical before/after any rewrite.
- Small, shippable steps; commit each working step.
