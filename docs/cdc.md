# CDC: keeping copies up to date from Postgres

CDC (change data capture) copies a table once, then applies every later insert, update, delete and truncate by reading
the database's log: Postgres's write-ahead log (WAL), or [MySQL's binlog](#mysql). Code: `src/pg2lake/cdc/`. It covers **Postgres → Iceberg, on local disk
or in S3**, from the interface, the command line and Python; for MySQL see below.

## The flow

The original design, with what each step is in the code:

| Design step | Version 1 |
|---|---|
| New connection, connection form | **New connection** on the home page, or `--url`, `-W`, `--schema`, `--home` |
| *(added)* Check the database | `pg2lake cdc check`: reads only, changes nothing |
| Conversion format | Iceberg (Parquet data files). Other formats: full copies with `convert` |
| Destination (local, AWS, ClickHouse) | A folder you choose with `--folder`: a path, or `s3://bucket/folder` |
| Snapshot scheduling and data replication plan | `cdc init TABLES --every 60s` (default 60 s, or 5 minutes to S3), saved in `warehouse/pg2lake.db` |
| *(added)* Create the replication slot | Part of `cdc init`, before the first snapshot |
| First snapshot | Part of `cdc init`, read at the slot's exact position |
| Fetch WAL logs → data replication | `cdc run`, repeating every `--every`; `--once` for a single catch-up; `cdc snapshot` for a manual one |

```
connection → check → plan → create slot → first snapshot → ┌─ fetch WAL → apply to Iceberg → confirm position ─┐
                                                           └──────────────── wait, repeat ────────────────────┘
```

### In the interface

- **Replication → Set up replication** (after opening a connection): tables (with the checks, and why a table
  is refused), format, destination, schedule, first snapshot. Nothing is created in Postgres before the last button.
- **Replication** lists every replication with its tables, destination, status and waiting log. **New replication** makes
  another one ([below](#several-replications)).
- **Open** shows one: whether its schedule runs, and when it last looked. **Snapshot settings** sets how often to
  take a snapshot, and how long to keep past data and the change log. **Postgres's log (WAL)** shows the positions, and the
  changes waiting (read without applying them).
- **History**: every change, newest first, grouped by day, by time frame (also from–to), type of change, table and row.
- **Snapshots**: totals and a table of captures. **Details** opens one: rows, changes, and the data as it was.
  **Take snapshot** makes a manual one.
- **Changes**: how many rows were inserted, updated and deleted, over time and per table. **See changes** lists them with
  their commit time, **Details** shows the old and new values, **History of this row** every change to one key, and
  **Proof from Postgres's log** the evidence.
- With more than one replication, History, Snapshots and Changes start with a field to choose which.
- **Other pages** use the latest table version on the next click. Storage lists replicated tables.

The schedule is a process of its own (`cdc/background.py`), so closing the page or the interface doesn't stop it. A
restart of the computer does: see below. It holds a lock file while it runs
(`state.runner`), which is how the page knows, even if the process was killed.
If snapshots take longer than the interval, they follow each other with a pause of a quarter of a second, so that a manual
snapshot, a move or `maintenance --apply` gets its turn.

### Stopping the schedule

A replication that doesn't run isn't harmless: Postgres keeps its log for it, which can fill the disk of the database, and MySQL deletes
changes that weren't read. The log can't be freed alone, because it holds what isn't copied yet. So **Stop the schedule** asks first:

- **Pause:** nothing is removed, and **Start again** goes on where it stopped.
- **End the replication:** the same as **Stop replicating**. Postgres no longer keeps its log for it. The copies stay, but starting again copies the
  tables from the beginning.

While it doesn't run, its page and the home page say so, with both ways on. They say since when, and for Postgres how much log is kept. The
home page only knows the size for connections whose password was entered, and asks no archived ones. It leaves out a replication that wasn't
stopped and captured something within the last day: it is probably run by cron with `cdc run --once`.

### After a restart of the computer

Open pg2lake. The home page lists the replications that were running when the computer or pg2lake stopped, also those of archived
connections. Those that you stopped, or that an error ended, are [listed apart](#stopping-the-schedule). Choose which ones go on:

1. Passwords aren't saved, so one popup asks for those that are needed. A wrong one holds back only its own database.
2. pg2lake checks that the database still has every change since the last read. If so, the replication goes on where it stopped.
3. If changes were deleted meanwhile, it says so and starts nothing. A new copy reads the whole tables, so it is never made by itself. (MySQL tables
   that a [foreign key](#mysql) changed are different: a replication that goes on copies those again, as always.)
4. If S3 can't be used, such as after a login expired, the replication runs and the page asks for a new login.

**Not now** hides the list until pg2lake is opened again. `cdc list` and `cdc status` say "interrupted" too, and `cdc run` goes on.
Nothing starts before you open pg2lake ([#90](https://github.com/aaadddi/pg2lake/issues/90)). Until then, the database may delete changes.

A file, `cdc-running`, tells the two apart (`state.interrupted`): it is made when `cdc run` starts, and removed when someone stops
it or an error ends it, but not when the system ends it (SIGTERM, a crash, a power cut). So `kill` counts as an interruption.

### Copying the tables again

Some things can't be repaired from the log: changes that were deleted before they were read, a table whose columns or primary key
changed, or another server that answers. The Replication page then says **This replication can't go on**, why, and offers **Copy the
tables again**. It is never done by itself, because it reads every row:

1. The page shows the tables with their sizes, and asks you to confirm that this loads the database.
2. The schedule is stopped, the tables are copied with the same settings, and the schedule starts again.

Until the new copies are complete, the present ones can be read. The lists of snapshots and changes stay; the rows of earlier snapshots
can't be opened any more. If the new copy fails or is interrupted, the page says so and you can try again,
with the same settings. It is also in a closed section of every
replication, for copies that may be wrong, such as after changes in MySQL with logging turned off (`sql_log_bin`).

In Python it is `lake.cdc().start_over()`, with the schedule stopped. On the command line, use `cdc drop` and then `cdc init ... --replace`, with
all options again.

### Several replications

One connection can have any number, also of the same table: one on this computer and one in S3, or one every 5 seconds
and one every hour.

```bash
pg2lake cdc init orders                                                    # the first is called main
pg2lake cdc init orders customers --replication backup --folder s3://my-bucket/lake
pg2lake cdc list
pg2lake cdc run --replication backup
```

- **Each works on its own**: its own slot, schedule, settings, snapshots and change log. If S3 is away, only the replications
  to S3 wait.
- **Each needs its own slot**, so Postgres keeps its log until the slowest one has read it. `cdc list` shows how much each
  holds. The changes are read once per replication.
- **`--replication NAME`** is only needed when there is more than one. A new one without a name is `main`.
- **Its copies are a target of their own**: `iceberg` for `main`, `iceberg@backup` for `backup`, in `query`, `verify`, `bench` and
  the interface ("Iceberg (backup)"). `verify` reads each at its own position.
- **Files**: `main` uses the project's `warehouse/`, as before there could be several. Every other one has a warehouse of its own
  in `warehouse/cdc-replications/<name>/`, with its catalog, records, change log and, unless another folder was chosen, tables.
- **A table without a primary key** gets its original `REPLICA IDENTITY` back when the last replication using it is removed.

### Changes to the original design

1. **The replication slot is created before the first snapshot.** Otherwise changes made while the snapshot runs, or
   between the snapshot and the first WAL read, are lost. The slot marks a position, the snapshot is read at that
   position, and replication continues from it: nothing is missed or applied twice.
2. **"Fetch WAL" comes before "data replication", and the two repeat.** The diagram ends at "Fetch WAL logs". Here each
   round fetches, applies, then confirms the position to Postgres, which only then may delete that WAL.
3. **A check step follows the connection form.** CDC needs settings a plain copy doesn't. One of them
   (`wal_level = logical`) needs a Postgres restart, so it should be reported before anything else is chosen.
4. **The format choice is limited to Iceberg.** The other file formats can't replace part of a table atomically.
5. **The schedule applies to replication, not to repeated snapshots.** After the first snapshot, changes keep the copy
   current. A new snapshot is only needed after a schema change (`cdc drop`, then `cdc init --replace`).

## Where the tables go

`<folder>/<schema>/<table>/`, with `data/` and `metadata/` inside. The folder is chosen in the Destination step or with
`cdc init --folder`; the default is the replication's warehouse: `warehouse/`, or `warehouse/cdc-replications/<name>/` for
any but the first. The Iceberg catalog, the snapshot records and the change log always stay there.

- A folder that already has files where a table would go is refused: clean-up deletes files the table doesn't use, so two
  projects may not share a table folder. `* ? [ ] { } ' " \ # % =` in the path are refused, because the engines read them as
  patterns.
- To change the folder later, [move the replication](#moving-to-another-folder).
- If the folder goes missing, such as on a disk that isn't connected, runs fail and nothing is written elsewhere. Postgres
  keeps its log meanwhile, and replication continues once the folder is back. The interface's pages say which folder is missing.
- Spark in Docker only sees this repository's folders, so it can't read tables in another one. DuckDB and ClickHouse can.

### In S3

```bash
pg2lake cdc init orders customers --folder s3://my-bucket/lake
pg2lake cdc run
```

The bucket must exist, and the login must be allowed to list, read, write and delete files in that folder. Where the login
comes from is described in [configuration.md](configuration.md#copies-in-s3).

- **What stays on this computer:** the Iceberg catalog, the plan, the snapshot records and the change log. The catalog says
  which version of a table is the current one. So a commit is one local step, after all its files are in S3: a lost
  connection leaves the table as it was, plus some unused files, which a later run deletes.
- **Losing `warehouse/` loses the way in.** The files in S3 are still there, but nothing says which are current. Back it up.
- **Defaults differ: files of 32 MB and a snapshot every 5 minutes** (local: 64 MB, 60 seconds). Changing one row downloads
  and uploads its whole file, and each run with changes makes some dozens of S3 requests per table.
- **When S3 can't be used** (no connection, an ended login, a missing permission), the run fails with the reason and `cdc run`
  tries again at the next interval. Nothing is lost, because Postgres keeps its log until a run works. That log takes space on
  the database's disk: `cdc status` and the Replication page show how much.
- **Use a login that stays valid**, an access key or a role, for replication that runs all the time. One from the browser
  ends after some hours. To choose one: [Signing in to S3](configuration.md#signing-in-to-s3).
- `cdc drop` works while S3 is away, so the slot can always be removed. Unused files may then stay in the bucket.
- Only DuckDB reads these tables. `pg2lake query` marks ClickHouse and Spark as "no copy". Other Iceberg readers need the
  path of a table's current `metadata.json`, which changes with every run.
- `maintenance --apply` works on them too. It downloads and uploads the whole table.
- In a table name, the characters refused in a path are refused for S3.

### Moving to another folder

```bash
pg2lake cdc move --folder s3://my-bucket/lake --dry-run      # what would be copied
pg2lake cdc move --folder s3://my-bucket/lake
```

In the interface: **Change destination** on the replication's page. In Python: `lake.cdc().move(...)`. It works between folders on
this computer, S3 folders and buckets, and in both directions between them.

1. The files of the current version are copied while the replication goes on. Clean-up leaves them alone meanwhile.
2. The replication is held for a moment. What changed since is copied, then every file's size and each table's number of rows are
   checked.
3. New Iceberg metadata is written for the copied files, and the catalog is pointed at it for all tables in one step. The log
   position moves along, so nothing is missed or applied twice, and no new first snapshot is needed.

- **Rows of earlier snapshots don't move**, also not those of manual ones: they are made of other files. The snapshot that is the
  current version can still be opened. The list of snapshots and the change log stay as they are.
- **The old files stay** unless `--delete-old` is given. They are no longer updated, and pg2lake doesn't delete them later. Moving
  back to that folder is refused while they are there.
- **Other tools** that read the old folder need the new address.
- **The interval stays the same**, unless you move between this computer and S3: then it becomes the default of the new place.
  `--every` sets another one. The target file size stays.
- **A failed or cancelled move changes nothing**, and the files copied so far are deleted. If the process is killed, the next run
  finishes or undoes the move.
- **The schedule goes on.** One that was started from the interface is restarted when the tables move from this computer to S3,
  so that it has the S3 login. One in a terminal needs a login of its own.
- Inside S3, files are copied by S3 itself, so one login must be able to use both buckets. Moving between two services, such as
  AWS and MinIO, isn't possible.

## Snapshots and the change log

A **snapshot** is all replicated tables at one position in the database's log. Its time is the database's clock, read together
with that position. There are three kinds: the *first* full copy, *scheduled* ones (listed only if something changed),
and *manual* ones (always listed). A snapshot stores no second copy of the data: it points to an Iceberg version of each table.

| What | Kept for | Setting |
|---|---|---|
| Data of a scheduled snapshot | 1 hour | `--retention` |
| Data of a manual snapshot | Until you delete it (an Iceberg tag protects it, also from `maintenance --apply`) | |
| Records of scheduled snapshots, and the change log | 30 days | `--history` |

**The change log** has one row per change, including several changes to one row between two snapshots: table, operation,
key, the complete row before and after, commit time, transaction id (Postgres only), position, and **the original message from
the database, byte for byte**. The log entry decodes that message again when you open it.

- Commit time, transaction id, position and the new values come from the database. "Before" comes from the copy as it was just before
  the change: Postgres sends no old values, except the key of a deleted row or a changed key. MySQL sends the complete old row too, so
  the log entry shows both, to compare.
- MySQL's message holds many rows, so only the bytes of the changed row are kept. They don't say which columns they belong to: MySQL's
  description of the table is saved with them, and takes space only once per file.
- The proof is only as good as the disk: whoever can write to `warehouse/` can edit the files. They aren't signed.
- **Old values stay on this disk**, also of rows deleted in the database, for as long as `--history` says. Set it shorter if
  deleted personal data must not stay.
- Files: `warehouse/cdc-log/<table>/*.parquet`, listed in `warehouse/pg2lake.db`. Written before the table's commit and
  listed after it; after a crash, the table's position decides whether a file is adopted or deleted.
- `cdc drop` keeps the history.

```bash
pg2lake cdc snapshot --name "before import"
pg2lake cdc history
pg2lake cdc changes orders --key 42
pg2lake cdc set --every 15m --retention 1d --history 90d
```

## What it needs from Postgres

`cdc check` reports each of these:

- `wal_level = logical` and a free replication slot.
- A user with `REPLICATION` (or `rds_replication` on Amazon RDS) that may read the tables, and either owns them and may create a
  publication, or uses [one that an administrator made](#a-publication-that-an-administrator-made).
- Ordinary, logged tables: no partitioned tables, generated columns or active row-level security.
- Column types whose WAL text converts to exactly what the snapshot stores (`sources/postgres/replication.py`, `CONVERTERS`). Refused:
  `interval`, composite and geometric types, ranges, `money`, domains, and arrays other than integer, text and boolean.

A primary key is not needed: see [below](#tables-without-a-primary-key). If connecting fails, the check says whether the network or the
login is the problem. If a right or setting is missing, it ends with all the SQL an administrator has to run, in a safe order.

Unless an administrator made the publication, `cdc init` is pg2lake's only write to the source database: one publication, one slot and, for tables without a usable
key, the setting described below. `cdc drop` removes both and puts the setting back.

### A publication that an administrator made

Only the owner of a table can publish it, and an owner can also change and delete its rows. With a ready-made publication, pg2lake
needs only `SELECT` and `REPLICATION`:

```bash
pg2lake cdc check orders customers --publication pg2lake -W    # shows the SQL for what is missing
pg2lake cdc init orders customers --publication pg2lake -W
```

In Python: `lake.cdc().init(["orders", "customers"], publication="pg2lake")`. The interface can't choose one yet.

- **pg2lake then creates only the slot** and never changes a table's settings, even if it may. `cdc drop` removes only the slot, and shows
  the SQL to remove the rest.
- **It has to send inserts, updates, deletes and truncates.** Row filters and column lists are refused: the copy could never match.
  So is `publish_via_partition_root`, with which changes to a partition can be missing without a trace.
- **Other tables in it are ignored.** In pg2lake's own publication, a change to a table that isn't replicated stops it.
- **`REPLICA IDENTITY FULL` must be set before a table without a key is published.** Otherwise Postgres refuses the application's
  updates. The SQL that `cdc check` prints does both in one transaction, or neither.
- **If the publication changes, replication may stop**, as with [pg2lake's own](#tables-that-change-names).
- **Name the tables** instead of using `FOR ALL TABLES` or a whole schema. With those, a table that is made `UNLOGGED` or moved to another
  schema for a while loses changes without a trace; `cdc check` warns about it, and `verify` finds the difference. A partition has to be
  named itself: one that is only published through its partitioned table is refused.

### Tables without a primary key

By default Postgres logs only the primary key of an updated or deleted row. For a table without one, or whose key can
round in the copy (`real`, `double precision`, bare `numeric`), `cdc init` runs `ALTER TABLE … REPLICA IDENTITY FULL`:
Postgres then logs the complete old row, and complete rows are compared.

- **Duplicates and NULLs work.** Each batch is reduced to how many copies of each row were added or removed. Identical
  rows can't be told apart, but it doesn't matter which one goes. If the copy lacks a removed row, replication stops
  with an error.
- **No data changes, but Postgres writes more log** for updates and deletes: 25% more (16 → 20 MB) for 40,278 updates of
  the 16-column TPC-H `lineitem`.
- **Order matters.** The setting is on before the table is published and stays until the publication is gone: Postgres
  refuses updates to a published table without it, which would break the application.
- The setting needs a short exclusive lock. If a long transaction holds the table, `cdc init` gives up after 5 seconds.
- The change log has no key for these rows, so a single row's history can't be followed; "before" comes from Postgres.

**An unread slot makes Postgres keep its WAL until the disk fills.** `cdc status` and every run show how much is held.
If you stop using CDC, run `cdc drop`.

## MySQL

*Since 2026-12-29 from the command line and Python, and on the Replication page. Not finished: see [what is missing](#what-is-missing-for-mysql).*

```bash
export PG2LAKE_KIND=mysql PG2LAKE_PG_DSN=mysql://me@db.example.com/shop      # every command needs them
pg2lake cdc check orders customers -W
pg2lake cdc init orders customers --log-limit 5GB -W
pg2lake cdc run -W
```

`-W` asks for the password. Instead of all this, the connection can be in [`pg2lake.toml`](configuration.md).

It works as for Postgres, with one large difference: **MySQL deletes its log by age, whether or not it was read.** So `cdc run` saves the
changes of the replicated tables on this computer as soon as MySQL logs them, in `warehouse/cdc-spool/`, and applies them from there
every `--every`. The first copy does that too, while it runs.

- **Keep `cdc run` running.** While nothing runs, changes are only in MySQL's log. If they are deleted there before it runs again, they are lost.
  `check` refuses a server that keeps its log for less than 24 hours and warns below 7 days.
- **S3 away, or an error while applying:** changes are still saved. After an error that a retry doesn't solve, `cdc run` keeps saving and says so; solve the
  problem, stop it and start it again.
- **`--log-limit`** is the disk space the saved changes may take, 2 GB by default; `cdc set --log-limit` changes it at any time. 5 GB of the disk
  always stay free. When it is full, saving waits until changes were applied. Nothing that wasn't applied is deleted. A transaction can
  exceed the limit by some MB before that is noticed.
- **`cdc status`** shows the space used and the warnings: MySQL can't be reached, little room, a log that may be deleted soon, changed settings, and
  [sessions with logging turned off](#changes-that-mysql-doesnt-log).
- **Lost changes stop replication.** The copy stays readable as it was. pg2lake never copies the tables again by itself after that, because it loads the
  database: [copy them again](#copying-the-tables-again) when it suits you.
- **What else stops it:** `ALTER TABLE` that changes columns or the primary key ([#68](https://github.com/aaadddi/pg2lake/issues/68)), `RENAME`, `DROP`, writes in statement format, a
  distributed (XA) transaction in two steps, and another server that answers. Indexes, comments, defaults, triggers and `TRUNCATE` are fine.
- **The saved changes are rows of your tables, not encrypted.** Only your own account can read the files.

Problems for each version of MySQL are in [the report](https://github.com/aaadddi/pg2lake/issues/71).

### Changes that MySQL doesn't log

An administrator can turn logging off for their own session with `SET sql_log_bin = 0`. What they change then is in the tables, but not in the
log, so the copy doesn't get it. pg2lake can't repair that, but it looks for such sessions and warns:

| It looks at | How often | What it sees |
|---|---|---|
| open sessions | every second; `--watch-sessions-every 10s` changes that, with `init` or `set` | who has logging turned off now, however they did it |
| MySQL's statistics of statements | when it connects, then every 5 minutes | that a session did it, also if it is closed by now |

- **The warning** is in `cdc run`, `cdc status` and on the Replication page. It comes when such a session is first seen and when it is gone, for new ones at most
  every 5 minutes. Replication goes on. `pg2lake verify` shows whether the copy misses anything; if so, [copy the tables again](#copying-the-tables-again).
- **pg2lake also says when it can't see enough**: the statistics are turned off or full, keep too little of each statement, or its login may not read them. The warning has the command
  that helps. A setting changed with `UPDATE performance_schema...` is back to its old value after a restart of MySQL, unless it is also changed in MySQL's configuration.
- **It also says when looking fails** for more than a minute, with the reason. It keeps trying, and replication goes on.
- **Connections:** if the login may have fewer than 8 at once (`MAX_USER_CONNECTIONS`), pg2lake doesn't keep one open for this. It then looks for open sessions only every
  5 minutes, on a connection that it opens for a moment anyway, and says so. Measured on MySQL 8.0 and 8.4 for one replication: the first copy needed up to 5
  connections, a running replication 3, and `verify` during it 6.
- **The times** in the warning are by this computer's clock, also if MySQL's differs.
- **What it can miss:** a session that is open for less than the interval, if it ran the `SET` in a stored procedure or a prepared statement, because
  the statistics don't show those. And all that happened while nothing ran here, if MySQL was restarted or its statistics were emptied since. Only `verify` finds everything.
- **The load:** one more connection, and one small query each time. On MySQL 8.4 it took 0.3 ms with a few sessions, 7 ms with 300 and 12 ms with 500.

### After an update of pg2lake

Restart `cdc run` and the interface. One that is still running the older version can show a replication whose settings a newer version saved, but it
refuses to run or change it, because it would lose what it doesn't know. The same holds if you go back to an older version. (Versions before this rule fail with an error instead.)

### Tables changed by foreign keys

Before 9.6, MySQL doesn't log the rows that a foreign key changes in other tables (`ON DELETE CASCADE`, `ON UPDATE CASCADE`, `SET NULL`). From 9.6 on it
does, unless `innodb_native_foreign_keys` is on. If your server doesn't, pg2lake does this:

1. `cdc check` names the tables that this can happen to, and the parents it comes from.
2. When a parent row is deleted, or a key that children refer to is changed, the child tables and all tables below them are marked: they may be out of date.
3. `cdc run` copies the marked tables again as a whole, all at one moment, and removes the marks. **At once the first time, then at most once an hour for each table.**
   `--copy-again-every 6h` changes that, with `init` or `set`.
4. `cdc status`, `cdc list` and `cdc run` say which tables are marked, since when, why, and when they may be copied again. `cdc history` shows when it was done.

What to know about it:

- **A new copy reads the whole table from MySQL.** Its tables are locked against writes for a moment, as for the first copy, and `ALTER TABLE` on them has to wait until
  the copy is finished. The other tables aren't updated meanwhile, but their changes are saved.
- **It is also done if no child row was affected**: MySQL doesn't say, and pg2lake doesn't look.
- **If it fails**, such as because a long transaction uses the table, everything else goes on, and it is tried again after 10 minutes. If several
  tables are copied together, each try can hold up writes to the others for up to 5 seconds.
- **The parent doesn't have to be replicated.** pg2lake then saves a note that something was deleted or changed in it, without any value.
- **The rows that the foreign key changed aren't in the change log**, only that the table was copied again. The pages History, Changes and Snapshots say so. History and Changes say it as long as the change log has changes from then, also if the snapshot was deleted. Earlier snapshots can still be opened.
- **Not noticed:** a foreign key that was added and removed again between two rounds; and what is above a parent that the login may not look at (`check` says so).
- A foreign key that is new and comes from a table that isn't replicated makes pg2lake copy the child table once, because its parent wasn't watched before.

### What is missing for MySQL

- **Starting by itself after a restart of the computer** ([#90](https://github.com/aaadddi/pg2lake/issues/90)): open pg2lake and choose what goes on.
- The change log has no transaction ids for MySQL. Changes captured before 2026-12-30 only show the bytes of their original message, not
  what they mean.

Measured on a laptop with MySQL 8.0 in Docker: 1.2 million waiting changes applied in 11 s, 0.9 GB of memory at most.
A transaction is held in memory while it is applied, so a very large one needs much more.

## How it works

**Snapshot.** `CREATE_REPLICATION_SLOT … EXPORT_SNAPSHOT` returns a position and a snapshot. DuckDB's transaction adopts
that snapshot (`SET TRANSACTION SNAPSHOT`) and uses the same reader and type conversions as `convert`.

**Fetch.** `pg_logical_slot_peek_binary_changes` returns whole committed transactions in commit order, in `pgoutput`
format, over a normal connection. Peeking doesn't move the slot. Changes are read in rounds of about 100,000.

**Fold.** `cdc/batch.py` reduces a round to the final state of each primary key. An update that changes the key deletes
the old one. Postgres leaves large unchanged (TOAST) values out of the WAL; they are filled in from the current copy.

**Apply.** Files holding a changed key are rewritten without those rows, and the new versions go into a new file. One
Iceberg commit swaps the files and records the position in the table property `pg2lake.cdc.lsn`.

**Confirm.** Only after every table is committed does the slot move forward. The position is saved in the project first, so
the slot is never ahead of it, whenever a crash happens.

### If it crashes

| Crash point | What happens on the next run |
|---|---|
| During the first snapshot | `cdc init` starts over: old slot and publication are removed first |
| Before a table's commit | The same changes are read again; the unused files are cleaned up later |
| After some tables committed, or before confirming | Changes come again; each table skips those up to its own position |
| While moving to another folder | The move is finished if the catalog was switched already, otherwise undone |

Data and position are committed together, so changes can't be applied twice. Each table is committed separately, so
after a crash two tables can be at different positions until the next run.

### If the disk is full

Replication stops writing before less than **100 MB** is free, because deleting old versions needs a little room itself. Nothing is lost:
Postgres keeps its log, and MySQL's is saved here as long as 5 GB are free.

- **Every run cleans up first.** Versions past `--retention`, expired change-log files and, if room is short or the last run had too little, files
  that failed runs left are deleted before anything new is read or written.
- **`cdc run` keeps trying** at every interval and goes on by itself once there is room. Versions are never deleted before their
  retention has passed, so with the default that can take an hour. To get room sooner, free some space or run `cdc set --retention` with a
  shorter time. Manual snapshots stay in any case.
- **The needed room is estimated** from the size of the files a run rewrites and of its changes. Other programs can still fill the disk
  meanwhile: then the run fails and is tried again in the same way. At 0 bytes free even the clean-up can't work, until someone frees some.
- **The first copy** isn't started with less than 100 MB free, but its size isn't estimated. If it doesn't fit, it is undone completely.
- **A table that has to be [copied again](#changes-that-mysql-doesnt-log)** needs about twice its size for a moment. Without that room, only this
  table waits.

### Stops with an error instead of guessing

A changed column list or type, a renamed or dropped table, a table removed from the publication, and a missing or
invalidated slot all stop replication with the reason. The copy stays at its last good position.

#### Tables that change names

Two replicated tables with the same columns can swap names, which is a common way to put a rebuilt table live. The log and the copies go by
name, so pg2lake also saves Postgres's own id of each table and of its place in the publication. It compares both with Postgres's catalog
before each run and after each round. Every table description in the log has the table's id too, and that is compared as well.
Replication stops and needs a [new copy](#copying-the-tables-again) if:

- a table has the name of another one now, even if no row changed since;
- a row was changed while its table had another name, even if the names are back;
- a table was taken out of the publication, even if it was added again, or the publication's options or owner were changed. Changes may
  have been lost in between, and the log doesn't show it. That also stops it after a harmless edit of the options.

Names that were changed and put back before any row changed are fine, and so is adding a table to the publication. The same check
runs during the first copy, which has to be made again if a table was swapped meanwhile.

**Replications from before 2026-12-31** have no saved ids for pg2lake's own publication. Their next run finds them in Postgres's catalog,
which still shows the tables that the publication was made for, in the plan's order. So they go on without a new copy, unless something
above has happened. If one of the tables inherits from another, the order says too little, so they always need a new copy.

Two things can't be found: a swap whose changes an older version already applied, and that was put back since;
and, from Postgres 18 on, changes made while the publication was gone, if someone dropped it and made it again with the same tables in
the same order. Up to Postgres 17, Postgres itself refuses to read its log then, so replication stops (tested with 17 and 18).
`verify` compares the rows as they are now: it counts those that still differ and shows examples. A row that was changed and changed back looks right,
although the change log lacks both changes.

A major upgrade of Postgres with `pg_upgrade` that keeps the slots (from version 17 on) probably gives the publication new ids, and
then a new copy is needed. Not tested.

**A changed primary key** stops it too. The copy finds rows by the key the table had at setup, and Postgres sends only the key
of a deleted row, so a delete logged under another key couldn't be applied. It is checked twice: in Postgres before each
run, and in the log itself, which holds the state of the time each change was made. The second also notices a key or
`REPLICA IDENTITY` that was changed and put back between two runs. Put back before a row of the table changed, replication
continues; otherwise it needs a new first snapshot. Dropping a key and adding the same one again, or `REPLICA IDENTITY FULL`,
changes nothing. Before 2026-12-30 such deletes were lost without an error: `verify` finds them. The same happened to every
delete from a table whose key has `INCLUDE` columns; one set up before then stops, and needs a new first snapshot.

One case isn't noticed: a key that is dropped with `REPLICA IDENTITY FULL` on, rows with the same key added, and the key put back,
all between two runs ([issue 91](https://github.com/aaadddi/pg2lake/issues/91)).

**A slot that is ahead of the project** stops it too. That happens when two copies of a project folder are used, such as on an
old and a new computer, or when an older backup is put back: they share the slot, and what one of them confirms, the other
can't read any more. It is checked after reading each round, before anything is written, and before anything that deletes files
or the slot: tidying up after a move, `cdc move` (before it starts, and before the old files go) and `cdc drop`. So a
move needs Postgres to be reachable.

- Use the newest copy, on one computer only. It isn't affected.
- `cdc drop` refuses in the older copy, because it would remove the slot the newest one needs. If that no longer exists, use
  `cdc drop --force` (in the interface, a box to tick), then `cdc init --replace`.
- Two computers that read the same round at the same instant, before either confirms it, aren't noticed until the next round. If
  their tables are in the same S3 folder, they can disturb each other's files.

## Costs and limits

Measured on a 6-million-row, 5-column table (Postgres 17 in Docker, Apple silicon laptop, one run each; time and peak
memory of the whole command):

| `cdc run --once` after | Time | Memory | Files rewritten | Written |
|---|---|---|---|---|
| One changed row | 1.0 s | 1.0 GB | 1 | 68 MB |
| 10,000 inserts | 0.7 s | 240 MB | 0 | 29 KB |
| 1,000 updates spread over the table | 1.4 s | 540 MB | 8 | 144 MB |
| One transaction updating 1,000,000 rows | 12.6 s | 2.9 GB | 5 | 72 MB |

"Files rewritten" and "Written" are from the measurement before the change log was added, and leave the log out. All four
together made 11 MB of log. For the last row, the log raised the time from 8.1 s and the memory from 1.3 GB.

The same command on `lineitem` without a key (6 million rows, 16 columns), comparing complete rows:

| `cdc run --once` after | Time | Memory | Files rewritten | Written |
|---|---|---|---|---|
| One changed row | 0.8 s | 390 MB | 1 | 6.9 MB |
| 10,000 inserts | 0.8 s | 300 MB | 0 | 345 KB |
| 502 updates spread over the table | 1.7 s | 1.7 GB | 4 | 168 MB |
| One transaction updating 510,291 rows | 17.3 s | 3.8 GB | 7 | 36 MB |

The first snapshot took 1.4 s. The copy was then identical to the source in DuckDB and ClickHouse.

To S3 (from the same laptop, bucket in `ap-south-1`, 1 million rows in 6 columns, one run each): the first
snapshot took 29 s together with two small tables, and one changed row 25 s, with 33 MB downloaded and 35 MB uploaded. With three
tables changing all the time, 160 statements a second, a run took 14 to 18 s. Every row then matched.

- **Rewrites whole files.** PyIceberg can't write delete files, so changing one row rewrites its file. Files are 64 MB by
  default (`--target-file-size`) to limit this. Updates spread over the whole table rewrite most of it.
- **Replaced files stay for a while**, so open queries keep working: snapshots older than `--retention` (default 1 hour)
  are expired, and their files deleted, at the start and the end of a run.
- **Small files build up**, one or more per run with changes. `pg2lake maintenance TABLE --apply` compacts them.
- **One large transaction is held in memory**, with every change it made.
- **Held WAL drops with a delay.** Postgres frees it some time after pg2lake confirms, so the reported number can stay at
  hundreds of MB for a while after a large catch-up.
- **Infinite dates, and years outside 1 to 9999,** are replicated exactly, but queries that filter on that column can't skip the
  files that hold one (see [formats.md](formats.md#infinite-dates-and-years-outside-1-to-9999)). A timestamp after the year 294247
  still stops replication with an error, because DuckDB can't hold it.
- **`ALTER TABLE … TYPE … USING` with the same type** rewrites values without any trace in the WAL. `verify` finds it.
- `verify` applies the waiting changes and compares both sides at one position of the log, so it can run while the application
  writes. It waits for transactions with open changes, up to `--timeout`. See [verification.md](verification.md).

## Tests

- `tests/test_cdc_logs.py`: only the Postgres modules know about Postgres, and each log module is complete.
- `tests/test_cdc_batch.py`: the decoder and the folding rules, without a database.
- `tests/test_cdc_postgres.py`: against a real Postgres (its docstring has the command), ending each scenario with
  `verify`: every supported type through snapshot and WAL, two sessions writing during the snapshot and replication,
  errors injected between commits, TOAST values, key changes, truncate, schema changes, `maintenance --apply` in between.
  Also tables that swap names, are replaced or taken out of the publication, with and without saved ids.
- `tests/test_cdc_ready_made.py`: an administrator's publication, used by a user with only `SELECT` and `REPLICATION`: every way it can
  change, other tables in it, and the SQL that `cdc check` prints, run as printed.
- `tests/test_cdc_verify.py`, `tests/test_mysql_verify.py`: `verify` on tables that are changing, after crashes, and when it can't finish in time.
- `tests/test_cdc_no_key.py`: tables without a key: duplicates, NULLs, random changes, every type, crashes, putting the
  setting back, and an application writing during setup and removal without a failed statement.
- `tests/test_cdc_destination.py`: another folder: every operation, refusals, moving, and a folder that goes missing.
- `tests/test_cdc_move.py`: moving to another folder: every direction while the tables change, stopped and killed at every step, S3
  lost at different points, a running schedule, and the commands and the page. Moving between two buckets of AWS isn't tested.
- `tests/test_cdc_turns.py`: whoever waits for the tables gets a turn when snapshots follow each other. Needs no server.
- `tests/test_cdc_older_copy.py`: an older copy of the project folder: nothing is written or removed by it, the newest goes on, and
  crashes around the confirming of a position aren't taken for one.
- `tests/test_cdc_several.py`: several replications: the same table twice, one repaired or removed without touching the other,
  a setup that fails, separate schedules, tables without a key, the commands and the pages.
- `tests/test_cdc_s3.py`: tables in S3: the connection cut at each of the 29 times one run uses it, retried by `cdc run`, a wrong
  login, failed and killed first snapshots, `maintenance --apply`, moving back, removing while S3 is away, the interface. Needs
  `PG2LAKE_TEST_S3`. With `PG2LAKE_TEST_CDC_S3=1`, the Postgres, no-key and history tests keep their tables there too.
- `tests/test_cdc_history.py`: snapshots and the change log against the statements the test ran: values, times,
  transaction ids, crashes at three points, merging and expiry, kept versions, the background process, the commands.
- `tests/test_cdc_recovery.py`: the background process ended by the system and killed, then recovered, on Postgres and MySQL; a deleted
  slot and binlog; a wrong password. `tests/test_app_recovery.py`: the list on the home page, without a server.
- `tests/test_app_cdc.py`, `tests/test_app_history.py`: the interface, clicked through against the same Postgres.
  `tests/test_app_mysql_replication.py`, `tests/test_app_mysql_history.py`: the same pages against MySQL.
- `tests/test_app_stop_replication.py`: pausing or ending one, and the reminders, with a real schedule and without a server.
- `tests/test_start_over.py`: copying all tables again: after `ALTER TABLE`, a lost slot, a new copy that failed, and while the schedule runs.

Not tested: Spark reading a replicated table, Postgres versions other than 17, and managed services.

## Next

Partitioned tables, reading S3 tables with ClickHouse and Spark, Google Cloud Storage, what is missing [for MySQL](#mysql), adding a table without starting over, and simple schema changes (added columns).
