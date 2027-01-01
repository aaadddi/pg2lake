# Design: MySQL and SQL Server as sources

Status, 2026-12-29: **the shared interface (section 3), reading values from MySQL's binlog, MySQL's setup checks
(`sources/mysql/replication.py`), its first copy (`sources/mysql/log.py`) saving its log (`sources/mysql/collector.py`) and applying it (`sources/mysql/messages.py`) are built. The rest is a proposal**, including all of SQL Server. Progress on MySQL:
[issue 51](https://github.com/aaadddi/pg2lake/issues/51). Problems per version of MySQL: [issue 71](https://github.com/aaadddi/pg2lake/issues/71).

Goal: copy tables from MySQL and SQL Server into open formats, keep Iceberg copies up to date from the databases' own change
records, and prove with `verify` that the copies are identical, as pg2lake does for Postgres.

How sure each statement is:

- **Tested**: tried on 2026-12-29 against MySQL 8.4.13 in Docker, with pg2lake's own DuckDB connection.
- **Documented**: from the vendor's documentation, linked at the end.
- **To test**: an assumption that a step below must check first. **Nothing about SQL Server was run**, only read.

## 1. In short

| | Postgres (works) | MySQL | SQL Server |
|---|---|---|---|
| Rows are read through | DuckDB `postgres` | DuckDB `mysql` (works) | DuckDB `mssql`, a community extension |
| Changes come from | WAL, decoded by `pgoutput` | Binlog, in row format | Change tables that SQL Server's CDC feature fills from its transaction log |
| pg2lake gets them by | SQL functions | Connecting as a replica | Ordinary `SELECT`s |
| Position | LSN, 64 bits | Binlog file number + offset | LSN, 80 bits |
| Who keeps unread changes | The slot, until pg2lake confirms | Nobody: deleted by age | Nobody: deleted by age, after 3 days by default |
| If pg2lake is away too long | The source's disk fills | **Changes are lost: start over** | **Changes are lost: start over** |
| Old values of a changed row | Key only, or all with `REPLICA IDENTITY FULL` | All, by default | All, except large values that didn't change |
| Changes made to the source | Publication, slot, sometimes a table setting | **None** | CDC on for the database and for each table |
| Restart needed | If `wal_level` isn't `logical` | If the binlog is off | No |

Two conclusions shape the design:

1. **Everything after "a list of changes" can be reused**: folding, the Iceberg commit, crash recovery, the change log, snapshots.
   What is new is one module per database that produces those changes.
2. **The worst risk is the opposite of Postgres's.** An unread slot fills the disk, but loses nothing. MySQL and SQL Server delete
   their log whether we have read it or not. So pg2lake has to watch the time left, warn early, and never continue over a gap.

## 2. What exists today

### Copying once (`convert`)

| Piece | MySQL | SQL Server |
|---|---|---|
| Connection, URL, TLS, password handling (`sources/mysql/source.py`) | Works | New `sources/sqlserver/source.py` |
| List tables, columns, sizes | Works | New, same functions |
| Files in six formats, Iceberg, Delta, S3 (`copies/`) | Works | Reused as it is |
| Type conversions (`export.portable_columns`) | Works | A few additions ([section 6](#6-types)) |
| `verify` for a copy made once, copy fingerprints | Works | Reused |
| A query on the source (Tables page) | Works (`sources/mysql/query.py`) | New: T-SQL has `TOP`, `[name]`, no `LIMIT` |
| Query and Benchmark pages on the live database | Not built | Not planned here |

`sources/__init__.py` says that a new kind is one module and one line in `SOURCES`. That is nearly true: `ui/views/home.py`,
`sources/query.py` and `cli/main.py` also have lists or choices per kind.

### Replicating (`cdc/`)

Before the interface was built:

| Module | Tied to Postgres? |
|---|---|
| `batch.py` (fold changes per key, or per whole row) | Only through the message classes it imports from `pgoutput.py` |
| `iceberg.py` (commit data and position together) | `write_snapshots`, the position's text form, and `converter` |
| `recorder.py`, `history.py`, `change_log.py`, `versions.py` | Position format, 64-bit position columns, decoding of the raw message |
| `state.py` | `slot`, `publication`, `identities` in `Pipeline` |
| `main.py` | Calls `postgres.*` throughout, and refuses other kinds |
| `moment.py` (same-moment `verify`), `replications.py` | Yes: slots and exported snapshots |
| `move.py`, `destination.py`, `background.py` | No |

## 3. One interface for change sources

`main.py` talks to an interface, and the Postgres code is behind it.

```
sources/
  logs.py           shared: picks the log module for Settings.kind, and lists what each has to provide
  changes.py        shared: Begin, Commit, Relation, Insert, Update, Delete, Truncate, UNCHANGED
  postgres/         source.py, log.py, replication.py, pgoutput.py
  mysql/            source.py, query.py, log.py, replication.py, row_values.py, json_binary.py
  sqlserver/        later: source.py, query.py, log.py
cdc/                shared replication code only
```

One folder per source was the user's decision on 2026-12-29.

Built on 2026-12-29 for Postgres. The exact functions are in the docstring of `logs.py`;
in outline:

| Function | Postgres | MySQL | SQL Server |
|---|---|---|---|
| `check(tables)` | As now | Settings, rights, tables | Edition, CDC, Agent, rights, tables |
| `prepare(tables)` / `undo()` | Publication, `REPLICA IDENTITY` | Nothing | Enable / disable CDC on the tables |
| `start(tables)` → position + a DuckDB connection that sees exactly that moment | Slot with exported snapshot | Short table lock | Short table lock |
| `read_round(from, until)` → neutral messages | Peek the slot | Read the spool | Select from the change tables |
| `collect()` | Not needed: the slot waits | Binlog → spool, all the time | To decide: 3 days is the default |
| `confirm(position)` | Advance the slot | Delete applied spool files | Nothing |
| `status()` | Bytes held | **Time left** until unread changes are deleted | **Time left** |
| `position_text(n)` | `16/B374D848` | `000042:1573`; the file's name is saved once | `0000002A:000001F8:0003` |

Three details need care:

- **`start` returns a connection, not a snapshot name.** Postgres can hand a snapshot to another session. MySQL and SQL Server can't, so
  the session that opens the snapshot must also do the copying. `verify` needs the same change in `rowcheck.py`, which today adopts a
  snapshot by name, also again after an error. For the new kinds, an error means taking a new moment.
- **Positions stay whole numbers in Python**, so comparisons don't change. MySQL: `file number << 40 | offset` fits in 64 bits. SQL Server's
  80 bits don't, and would overflow `cdc_change_files.end_position` (SQLite) and `commit_lsn`, `lsn` (Parquet). For SQL Server these hold
  fixed-width hexadecimal text, which sorts correctly. A project folder never mixes kinds, so existing logs need no migration.
- **"Already applied" stays `commit position < applied position`.** For MySQL the commit position is where the commit event starts, and
  the applied one is where it ends. For SQL Server, the applied one is the commit LSN plus one.

## 4. MySQL

### Connecting

- Rows: as now. Changes: a second connection, with **`mysql-replication`** (Apache 2.0, pure Python, on top of PyMySQL, MIT), in a new extra
  `pg2lake[mysql]`. It connects like a replica (`COM_BINLOG_DUMP`), and supports 8.4 since 1.0.16. Oracle's own connector and
  `mysqlclient` are GPL, a poor fit for an Apache-2.0 package.
- The address, login and TLS options come from the same DSN. The library's speed and values are **to test** first (step 2). The alternative
  is a decoder of our own, like `pgoutput.py`.

### The log

The binlog holds every committed change in commit order, for the whole server. In row format, each event has the complete rows.

| Setting | Default in 8.4 (tested) | Needed |
|---|---|---|
| `log_bin` | `ON` | `ON` (changing it needs a restart) |
| `binlog_format` | `ROW` | `ROW` |
| `binlog_row_image` | `FULL` | `FULL` |
| `binlog_row_metadata` | **`MINIMAL`** | `FULL`: column names, signs and enum values. `SET GLOBAL`, no restart |
| `binlog_row_value_options` | empty | empty: `PARTIAL_JSON` leaves out parts of JSON values |
| `binlog_expire_logs_seconds` | 30 days | 7 days or more; at least 24 hours |

- **Rights (tested):** `SELECT` and `LOCK TABLES` on the database, `REPLICATION SLAVE` and `REPLICATION CLIENT` on the server. No `RELOAD`, no
  `SUPER`.
- **Amazon RDS:** the binlog exists only with automated backups on, and is deleted as soon as possible unless
  `mysql.rds_set_configuration('binlog retention hours', 24)` is set (at most 168). `check` has to look for this.

### The library, tested

*2026-12-29, `mysql-replication` 1.0.17, MySQL 8.4.13 and 9.6.0, `binlog_row_metadata = FULL`. Each value was compared with the first copy's.*

**Speed**, one process, 12 columns: 69,000 inserted rows/s, 34,000 updated rows/s (old and new row), 14,000 one-row transactions/s. Rows
of a table that isn't replicated are skipped at 2.8 million/s.

**Values:** 33 types with about 6,000 random rows, with updates and deletes, and 12,000 random JSON documents:

| Type | Result |
|---|---|
| Integers, `decimal` up to 38 digits, `float`, `double`, dates and times, text in utf8, latin1, gbk and cp1251, `blob`, utf8 `enum` | Right as they come |
| Unsigned `bigint`, `bit`, `year` 0, `time`, `binary(n)`, empty binary values, `set`, zero timestamps | Right after a small conversion |
| **Negative `time` with fractions** | **Wrong in the library:** `-00:00:01.000001` arrives as `-00:00:01.999999` |
| **`json`** | Content right, but the library gives the same for SQL `NULL` and JSON `null`, and changes dates, times and bytes stored inside JSON |
| **Text in utf16; `enum` in latin1 with letters such as `ß`** | **Wrong without an error** |
| `decimal` above 38 digits | Not the same digits as the first copy |

Partly zero dates (`2024-00-10`) can't be read by the first copy either: K39 in [PROJECT.md](PROJECT.md#15-known-issues).

**Decided by the user on 2026-12-29:** use the library, read JSON and times with our own code, and refuse the rare types: text in other
character sets than utf8, ascii, latin1, gbk and cp1251, `enum` and `set` values with special letters outside utf8, and `decimal` above 38
digits. Built in `sources/mysql/row_values.py` and `json_binary.py`; nothing in the library had to be patched. 83,000 inserted and 41,000
updated rows/s.

**Not tested:** MariaDB, TLS, reading for days, very large transactions.

**Solved with the extra `mysql`, which installs it:** PyMySQL needs the extra package `cryptography` for MySQL's default sign-in when the connection isn't encrypted.

### First snapshot

```
session A:  LOCK TABLES orders READ, customers READ      waits for open writes to them, at most 5 s
session B:  read one row                                 the snapshot now exists (DuckDB)
session A:  SHOW BINARY LOG STATUS                       the position
session A:  UNLOCK TABLES                                the application goes on
session B:  copy all tables                              minutes or hours, without any lock
```

**Tested** with four sessions writing without pause to two tables: with the lock, snapshot and position matched exactly in 8 of 8 tries.
Without it, in 0 of 8: they were 122 to 166 transactions apart per writer. The lock lasted 11 to 30 ms. If a long transaction holds a
table, writers would queue behind the lock, so the wait is limited and setup gives up.

DuckDB reads everything inside one transaction over one connection, so all tables show the same moment (tested). InnoDB tables only.

**Built on 2026-12-29** in `sources/mysql/log.py`. What the first tests hadn't shown:

- **The server's isolation level matters.** With `READ COMMITTED`, which many servers use, every query in a transaction shows a newer state,
  so the copy would silently not be of one moment. Session B therefore sets `REPEATABLE READ` for itself. `START TRANSACTION` can't be sent
  through DuckDB, so B turns autocommit off, and its next read begins the transaction.
- **MySQL itself refuses changes** from session B (`transaction_read_only`), because DuckDB's connection can't be read-only here.
- **`TRUNCATE` or `ALTER TABLE` during the copy** makes setup fail with the reason, and nothing is kept. MySQL can't show the old rows then.
- **A position past 4 GB in one file**, which a single huge transaction can cause, is refused: MySQL can't be asked for the log from there.
  MySQL begins a new file after such a transaction, so this lasts only a moment.

Tested on 8.4 and 9.6, with both isolation levels: with four sessions writing, the copy plus the binlog after its position gave exactly
MySQL's rows, in three tables, one of them without a key.

### Changes

| In the binlog | Becomes |
|---|---|
| `Write_rows`, `Update_rows`, `Delete_rows` | insert, update (complete old and new row), delete |
| `Xid` | commit |
| `Query: TRUNCATE` (tested: it arrives as text, not as rows) | truncate |
| `Query: ALTER / DROP / RENAME` of a replicated table | stop with the reason and ask for a new snapshot, as for Postgres (decided 2026-12-29). Better: [issue 68](https://github.com/aaadddi/pg2lake/issues/68) |
| `Query` with `INSERT`, `UPDATE`, `DELETE` | stop: someone wrote in statement format |

Tables without a primary key work without changing anything, because the old row is always complete.

The server sends the changes of *all* its databases, and pg2lake throws the others away. On a busy server with one small replicated
table, that is mostly wasted reading.

### Not losing the log

MySQL deletes binlog files by age. The way around it is to **stop depending on MySQL's copy**: fetch the log all the time, store it
ourselves, and apply it later. Today's Postgres loop does both at once, every 60 s or 5 min, which is safe only because a slot waits.

```
MySQL binlog ──► collector (always connected) ──► spool on our disk ──► apply (every 60 s) ──► Iceberg
                 saves within about a second       kept until applied     may fail or wait: nothing is lost
```

1. **The collector** runs inside `cdc run`, separately from applying. It writes the events of the replicated tables, with the transaction
   boundaries, to `warehouse/cdc-spool/` and flushes them to disk before it counts them as fetched. Other databases' rows are never stored.
   It starts right after the first snapshot's position is known, so a snapshot that takes hours is covered too.
2. **Applying reads only the spool.** S3 being away, a full rewrite or a stopped apply no longer brings the deadline closer. A spool
   file is deleted when every table has committed past it.
3. **Retention covers the time pg2lake is off**, the one case the collector can't. `check` refuses less than 24 hours and warns below 7 days.
   MySQL's default is 30 days. RDS keeps almost nothing unless set, at most 7 days.
4. **No promises about time** (decided 2026-12-29). Shown are only measured facts: until when changes are saved, the disk used, the limit, what the last
   hour added, and MySQL's retention setting. After half of the retention without saving anything: a warning. After three quarters: a stronger one.
5. **Every gap is found.** Before connecting, the file must still be in `SHOW BINARY LOGS` and `server_uuid` the same. While reading, file
   numbers must follow each other and each event must start where the last one ended. Otherwise replication stops.
6. **After a gap, copy again.** The old copy stays readable at its last good position until the new first snapshot replaces it. pg2lake asks first,
   because a full copy loads the database; `--recopy-after-gap` can allow it beforehand.

#### The collector, as built

*2026-12-29, `sources/mysql/collector.py`, `binlog.py`, `spool.py`. Applying: `messages.py` and `statements.py`, since the same day.*

- **MySQL's original bytes are saved**, so a value that was read wrongly can be read again. `mysql-replication` can't give them, and reconnects
  without checking for gaps. So pg2lake asks for the log itself, and the library only reads the values.
- **Where to go on after a crash** isn't a number saved elsewhere, but the end of the last complete transaction in the files. Every record has a checksum.
  Anything after the first wrong or missing one is removed and read from MySQL again.
- **MySQL reports once a second** when there is nothing new. After 30 seconds of silence, or a lost connection, pg2lake connects again, waiting 1 to 60
  seconds between tries, and warns after 5 minutes. A wrong password or missing right isn't tried again: it could lock the account.
- **`RESET BINARY LOGS`** starts the numbering again. The time MySQL began each file is saved, so another file with the same number is recognised.
- **A disk limit the user chooses**, 2 GB by default, and 5 GB always stay free. When it is reached, collecting waits, and goes on by itself when there is
  room. Nothing that wasn't applied is deleted.
- **A transaction over 4 GB** isn't a reason to stop. MySQL's own numbers start again at 4 GB, so pg2lake counts itself. After a lost connection it reads that
  transaction again.
- **The files hold rows of the user's tables, unencrypted.** Only the user's own account can read them. Statements about users and passwords aren't saved.
- **`SET sql_log_bin = 0`**: MySQL's statistics show that it was used, when, and in which open sessions, but not which tables were changed. Reading them needs `SELECT`
  on `performance_schema`. Checked at setup and every 5 minutes, open sessions every second (`sources/mysql/hidden.py`); without the right, the user is told that it can't be checked.

**Tested** on MySQL 8.4 and 9.6: four sessions writing while pg2lake was killed at random, its connection cut or silent, and the disk or limit full: the first copy plus
the saved changes were always exactly MySQL's rows. MySQL itself killed twice and restarted once under load: 7,838 rows, the same 7,838 saved. A 4.4 GB transaction, cut
off right after it: complete, with 175 MB of memory. Speed: 458,000 rows/s, 22,000 one-row transactions/s.

**Not tested:** MySQL 8.0, RDS and Aurora, running for days, Windows, and real power cuts.

#### Checking the retention, and the command to raise it

`check` reads the setting before anything is created, and every run reads it again, because someone can lower it later.

| Retention | Setup | While running |
|---|---|---|
| No expiry (`0`, or `binlog_expire_logs_auto_purge = OFF`), or 7 days and more | Goes on | Nothing |
| 24 hours to 7 days | Goes on, with a warning and the command | Warning if it was lowered |
| Under 24 hours, or unset on RDS (Aurora keeps 24 hours then) | **Refused**, with the command | Error in `cdc status` and on the page; replication goes on |

The command is shown for the server that was found, with a button to check again:

| Server | Reading it | Raising it to 7 days |
|---|---|---|
| MySQL 8 | `SELECT @@binlog_expire_logs_seconds` | `SET PERSIST binlog_expire_logs_seconds = 604800;` |
| MariaDB 10.6+ | the same | `SET GLOBAL binlog_expire_logs_seconds = 604800;` **and** the same line under `[mysqld]` in its configuration file |
| RDS, Aurora | `CALL mysql.rds_show_configuration` | `CALL mysql.rds_set_configuration('binlog retention hours', 168);` |

- **Tested** on MySQL 8.4 and MariaDB 11.8: a user with only the replication rights can read the setting, but not change it. The new value
  applies at once. After a restart MySQL kept it, and MariaDB, which has no `SET PERSIST`, was back at its old value. The RDS row is from the
  documentation, which also says that Aurora keeps 24 hours when nothing is set, so there it is a warning (decided 2026-12-29). Also from there: how to recognise RDS and which rights reading needs: to test.
- **pg2lake never runs the command itself.** It needs an administrator, and it makes the production server use more disk.
- **So the disk space is shown with it.** Built: how much the log takes now. Still to do: the sizes in `SHOW BINARY LOGS` over the time they cover give the log per day, times 7.
- The setting is a promise, not proof. Files can still be purged by hand, so the gap checks stay.

**Does an open connection protect files? Tested on 8.4** with a real replica that had stopped taking data:

| | Unread files |
|---|---|
| Replica connected, automatic expiry | **Kept**, also all later ones |
| Replica connected, `PURGE BINARY LOGS` | **Kept**, with a warning |
| Replica disconnected, automatic expiry | **Deleted at once** |
| `binlog_expire_logs_auto_purge = OFF`, nobody connected | Kept, without limit |

So a connected collector is a second safety net, but not the main one: it was tested for seconds, the server may drop a connection that stalls
for long, and it ends with any network fault. Whether RDS's own clean-up respects it is to test.

**Not chosen:** switching expiry off and purging ourselves would work like a Postgres slot. But it needs admin rights, can fill the
production disk if pg2lake is forgotten, and purging could take files from the user's other replicas.

**What remains:** if pg2lake is off for longer than the retention, or an administrator purges files meanwhile, changes are gone. No tool that reads
the binlog can prevent that. We can only make it rare, and never hide it. The usual cause would be a restarted computer, because a
schedule started from the interface doesn't come back by itself (K29). So K29 must be fixed before MySQL replication is released. The spool holds
data that isn't anywhere else once MySQL has deleted it, so it belongs on a disk that survives a restart.

### What would silently break a copy

1. **Foreign keys with `ON DELETE CASCADE`, `ON UPDATE CASCADE` or `SET NULL`. Tested on 8.4:** deleting a parent row removed two child rows,
   and the binlog held only the parent. The copy of the child table would keep them forever. MySQL 9.6 writes them to the binlog (tested), unless
   `innodb_native_foreign_keys` is on. MariaDB 11.8 doesn't write them either (tested).
   **Such child tables are not refused:** `check` warns, and a new snapshot repairs them. See
   [Cascading foreign keys](#cascading-foreign-keys).
2. **`SET sql_log_bin = 0`** hides a session's writes. Nothing in the log shows it; only `verify` finds it.
3. **The log was deleted before we read it**: see [Not losing the log](#not-losing-the-log).
4. **Another server answers** (failover, restored backup), where the same position means something else. We save `server_uuid`
   and stop if it differs. Continuing after a failover needs GTIDs: a later version.

### Cascading foreign keys

*Decided by the user on 2026-12-29. The first version is built (`sources/mysql/cascades.py`, `cdc/out_of_date.py`), except for the Replication page.*

**First version: warn, and copy again.** If the server's version doesn't log cascades:

1. `check` warns, and names the child tables and their foreign keys.
2. When the binlog shows a parent change that can cascade, the child tables, and every table below them, are marked "may be out of date".
3. **pg2lake takes a new snapshot of all marked tables by itself**, at one moment, and removes the marks.
4. **The user is told what is happening**, on the Replication page, in `cdc status` and in the output of `cdc run`: which tables may be out
   of date and since when, which parent change caused it, when the next snapshot starts, that it is running, and that it is done or failed.
   After a failure the mark stays, and it is tried again.

At once the first time, then at most once an hour per table. The user can change that. After a failure it is tried again after 10 minutes.

**As built**, with three more decisions of the user from 2026-12-29:

- **A parent that isn't replicated** is watched by the collector, which saves only a note: which table, deleted or which key column changed, and the
  place in the log. No values.
- **The change log** doesn't list the rows that differ. The snapshot's record says that the table was copied again.
- **Order:** the snapshot is opened, the log is applied to all tables up to its place, and then each marked table gets the new rows in one Iceberg commit. So
  the change log misses no logged change, and earlier versions stay.
- The marks come from the log, not from what was applied. So a table that is ahead of its child tables hides nothing from them, and it doesn't
  matter in which order the tables are saved.

**Tested** on 8.0, 8.4 and 9.6: 75 stops after random writes to a chain of four tables, for each version, with every row compared, and no wrong row; and
pg2lake cut off at 10 places.

If the version logs cascades, the child rows arrive as normal changes and nothing special is done. **Tested on MySQL 9.6.0 on 2026-12-29:**

| `innodb_native_foreign_keys` | Each kind of cascade | Busy random writes, applying only the log |
|---|---|---|
| `OFF`, the default | 8 of 8 right: every child row is in the binlog | 6 runs, about 394,000 transactions: no wrong row at 99 moments or at the end |
| `ON`, the old behaviour | 7 of 8 wrong: only the parent is in the binlog | 1 run: 1,428 wrong rows |

The kinds: a chain of three tables, `SET NULL`, changed keys, a changed unique column, a table that refers to itself, several parents at once,
`REPLACE`, and checks turned off. So `check` must read the setting, not only the version. **Not tested:** reading from a 9.6 replica whose primary is older.

**Later: repeat the cascade in the copy**, as described and tested below. It avoids most of the full copies.

**The check.** Setup and every later run read the server's version and the foreign keys. If the version doesn't log cascades (MySQL before
9.6, 9.6 or later with `innodb_native_foreign_keys` on, and MariaDB), the user gets a warning that names the tables and keys.

**The later method: repeat the cascade in the copy.** When the binlog shows a parent row deleted, or its referenced key changed, pg2lake finds the
child rows in the copy as it stands at that place in the log, and does what InnoDB did: delete them, empty the column, or set the new key.
Then the same for the children of those rows. MySQL isn't asked anything. Where the server logs cascades itself, nothing is repeated.

Rules:

1. **Save child tables before their parents.** Each table is its own Iceberg commit. If a crash comes after the parent was saved, the next
   run no longer finds the rows in between, and the cascade stops there.
2. **Every table in a chain must be replicated**, for the same reason.
3. **Skip changes made with `foreign_key_checks = 0`.** The binlog marks them (flag 2 of a row event), and MySQL didn't cascade.
4. **A child table that is already past this place in the log is not changed**, but its rows still lead to the next table.

**Fallback: copy the whole child table again**, at its own log position, if a table in the chain isn't replicated or a foreign key changed.
Until then the table is marked "may be out of date". At most once an hour per table, as above.

A new copy moves that table ahead of its child tables in the log, so later cascades through it would be missed. Two ways to solve that:

- **A. Copy its child tables again too**, and theirs, all from the same moment.
- **B. Bring all tables to the new copy's place in the log first**, then replace only that table.

**Recommended after the test below: A.** The first version copies the tables below a marked one too, for the same reason. B is right only if the table was right before. If it was wrong, wrong
cascades have already gone through it to its child tables, and B leaves those as they are. A wrong table is the reason for the fallback.
A costs more: a table high up in a chain means copying nearly everything below it. Two more rules come with A:

5. **In a fallback too, save child tables before their parents.** After a crash, normal rounds can go on, and the rest is copied later.
6. **Save the mark "may be out of date" before the tables.** Otherwise a crash in between loses it.

`verify` stays the safety net: it compares every row with MySQL.

**Tested on 2026-12-29 with a throwaway script, MySQL 8.4.** Five sessions wrote at random to 7 tables: chains, a table that refers to
itself, `SET NULL`, changed keys, checks turned off, rollbacks and simulated crashes. Then every row was compared:

| Method | Wrong rows at the end | Runs |
|---|---|---|
| Log only | 1,374 to 1,408 | 3 |
| Look up the affected rows in MySQL | 1, 8, 16 | 3 |
| The same, also looking up new keys and rows without a parent | 0, 0, 1 | 3 |
| **Repeat the cascade in the copy** | **0** | 9 |
| The same, but parents saved first | up to 78 | 9 |
| The same, but a table in the chain not replicated | 341, 365 | 2 |

The chosen method was also right at all 95 moments compared while writes went on (about 277,000 transactions, 427 simulated crashes).
Looking rows up is weaker because MySQL shows them as they are now, not as they were at our place in the log.

**The fallback, tested the same way on 2026-12-29:** 7 runs, about 146,000 transactions, a table copied again every second round, with
crashes in between. "Moments" are exact comparisons of every row while writes went on, plus the end of each run:

| Situation | Fix | Moments with wrong rows | Most wrong rows |
|---|---|---|---|
| The table was still right | none | 100 of 135 | 127 |
| | **A** | **0 of 135** | 0 |
| | A, but parents saved first | 27 of 135 | 98 |
| | B | 0 of 135 | 0 |
| The table was already wrong (a new foreign key noticed late) | **A** | **0 of 122** | 0 |
| | B | 34 of 135 | 44 |
| A table in the chain isn't replicated, marked tables copied again | A | 0 of 135 | 0 |

In the second situation, moments before the wrong table was copied again don't count. In the third, tables marked at that moment don't.

**Not tested:** real Iceberg tables (the copies were small, in memory, whole numbers only), text keys whose collation treats `A` and `a` as
equal, child tables without a primary key, a real `ALTER TABLE` of a foreign key (the test only
pretended not to know one), and MariaDB.

## 5. SQL Server

### Connecting

- **Everything through DuckDB's `mssql` extension**: rows, table lists and change tables. It needs no ODBC driver and no new Python package. It is
  MIT-licensed and published for DuckDB 2.0.1 on Linux, Windows (x64) and Apple silicon, **not on Intel Macs or Windows on ARM**.
- **The risk:** it is made by a small team outside DuckDB, is less than a year old, and is at version 0.3.0. A wrong value there would be wrong
  on both sides of `verify`. So the tests compare it with values SQL Server formats itself.
- **Plan B:** Microsoft's own `mssql-python`, which returns Arrow batches that DuckDB reads. It has wheels for Intel Macs too, but adds a
  driver and `azure-identity`.
- `Settings.schema` is the schema (`dbo`), as in Postgres. The database is part of the URL:
  `sqlserver://user@host:1433/shop?encrypt=true`.

### The log

SQL Server's transaction log can't be read in a supported way. Its own features on top of it:

| Feature | Gives | Fits? |
|---|---|---|
| **Change Data Capture** | Every change with old and new values, in tables we can query | **Yes** |
| Change Tracking | Only *which keys* changed. All editions, also Express | Later, for Express: no history, no old values |
| Change Event Streaming (2025) | Pushes events to a message broker | No: needs a broker |

With CDC on, a background job reads the log and writes to `cdc.<schema>_<table>_CT`: one row per insert and delete, two per update (old, new),
with the commit LSN, the order within the transaction and a mask of changed columns.

What it needs (documented):

- **Enterprise or Standard edition** (or Developer, for tests). Not Express or Web. Azure SQL: any vCore tier, or S3 and up.
- **SQL Server Agent running.** On Azure SQL Database a scheduler does this, every 20 seconds.
- **`sysadmin`, once,** to turn CDC on for the database (on RDS: `msdb.dbo.rds_cdc_enable_db`). After that, `db_owner` is enough for the tables.
- **`ALLOW_SNAPSHOT_ISOLATION ON`** for the first copy. `READ_COMMITTED_SNAPSHOT` isn't enough: it covers one statement, not a transaction.

### What turning CDC on does to the application

This is more intrusive than Postgres or MySQL, so setup lists it and asks first:

- **`TRUNCATE TABLE` fails** on a table with CDC, and so does changing its primary key.
- **Writing a large value over 64 KB fails**, unless `max text repl size` is raised. `check` compares it with the tables' columns.
- If the capture job stops, the transaction log can't be shortened, and grows.
- Each change is written once more, and stays for 3 days.
- Online index operations aren't supported.

**Who does what:** pg2lake shows the statement for the database, for an administrator to run. After a confirmation, it turns CDC on for the
tables itself, and `drop` turns off only what it turned on. If a table already has CDC for another tool, pg2lake reads that instance if it
has all columns, and never removes it. A table can have at most two.

### First snapshot

```
              enable CDC on the tables
session A:    BEGIN; SELECT TOP 1 ... WITH (TABLOCK, HOLDLOCK) on each table       waits for open writes, at most 5 s
session B:    BEGIN (snapshot isolation); read one row                            the snapshot now exists
session A:    log_end_lsn from sys.dm_db_log_stats                                the position
session A:    COMMIT                                                              the application goes on
session B:    copy all tables
```

The idea is the one tested on MySQL, but here it is **to test**, including whether `log_end_lsn` separates commits exactly. It needs the right
`VIEW SERVER STATE` (from 2022: `VIEW SERVER PERFORMANCE STATE`). Plan B: write a marker row to a small table with CDC and use its LSN.

The extension (0.3.0) sets the isolation level before `BEGIN` with `transaction_isolation 'snapshot'`, and refuses to attach if the database
doesn't allow it. That order matters: SQL Server can't switch a
running transaction to it.

### Changes

1. The end of the round is `sys.fn_cdc_get_max_lsn()`: how far the capture job got, not how far the database is.
2. Read each change table between the two positions, ordered by commit LSN, `__$command_id`, `__$seqval`, `__$operation`.
3. **Check `sys.fn_cdc_get_min_lsn` before and after reading.** If clean-up passed our position meanwhile, rows are missing: stop, start over.
4. **Check `cdc.ddl_history`.** CDC ignores added columns and fills dropped ones with NULL, *without an error*. Such a round is never
   applied.
5. Pair rows 3 and 4 as one update. Large values are NULL in the old row if they didn't change, so take them from the new one.

The change tables are read by the same reader as the snapshot, with the same type conversions. So there is no separate converter per type,
which was the most delicate part of the Postgres version.

**`verify` at one moment** has to wait until the capture job has passed the moment. On a quiet database `max_lsn` may not move for minutes.
Whether `sys.dm_cdc_log_scan_sessions` shows it sooner is **to test**; the marker row is plan B again.

**The change log's proof is weaker here.** Postgres and MySQL give the original log bytes. SQL Server gives the row of its change table, so
that is what we keep, and the page must say so.

## 6. Types

Rule, as for Postgres: a type is replicated only if a test shows that snapshot and log give the same value. Anything else is refused by name.

**MySQL.** How each type arrives today (tested). The binlog values must be brought to the same form:

| MySQL | In the copy | Watch out |
|---|---|---|
| integers, `year` | integer; unsigned: the next larger type, 64-bit: `decimal(20,0)` | Sign only in the binlog with `binlog_row_metadata = FULL` |
| `decimal(p,s)` up to 38 digits | the same | Above 38: `double`, so not usable as a key |
| `float`, `double` | the same | Never used as a key |
| `timestamp`, `datetime` | timestamp (`timestamp` in UTC) | Zero dates become NULL ([K33](PROJECT.md#15-known-issues)): replication should do the same and say so |
| `time` | text, such as `-100:11:12.5` | The binlog library gives a duration: format it the same way |
| `enum`, `set` | text | Numbers in the binlog |
| `json` | text | Binary in the binlog. Spaces and key order must match exactly; else refuse it at first |
| `bit(1)` / `bit(n)` | boolean / bytes | |
| `binary(n)` | bytes, filled up with zeros | The binlog leaves out the zeros at the end (to test) |
| `char(n)` | text without spaces at the end | |
| spatial types | bytes | Refuse at first |

**SQL Server.** From the extension's documentation, to test:

| SQL Server | In the copy | Watch out |
|---|---|---|
| `tinyint` … `bigint`, `bit`, `decimal`, `money`, `date` | the matching type | `tinyint` is unsigned |
| `datetime2(7)` | timestamp, microseconds | **Loses the 7th digit.** With the extension's default setting, years outside 1677–2262, such as the common `9999-12-31`, **become NULL**: we must set `datetime2_7_as = 'timestamp'` |
| `datetimeoffset` | timestamp in UTC | The original offset is lost |
| `time(7)` | text | Loses the 7th digit |
| `uniqueidentifier`, `xml` | text | |
| `rowversion` | bytes | |
| `text`, `ntext`, `image` | text, bytes | CDC never has their old values: refuse in tables without a key |
| computed columns | — | Always NULL in CDC: refuse in replication; `convert` can copy them |
| `sql_variant`, `hierarchyid`, spatial | — | Refuse at first |

`verify` can't see these losses, because both sides go through the same reader. `convert` must therefore announce them, as it does for
`numeric` today.

## 7. Getting to an open format

Nothing new is needed after reading:

- **Once:** source → DuckDB → Parquet, ORC, Avro, Vortex, Lance or Arrow IPC, on disk or in S3. Iceberg and Delta are registered over the Parquet files.
- **Kept up to date:** first snapshot → Iceberg table → each round is folded to the final state per key, the affected files are rewritten, and
  the data and position are saved in one commit. Iceberg only, as for Postgres: replication to other formats is a separate piece of work.

A crash is handled as today. Changes are read again from the position in the table, and each table skips what it has.

## 8. Order of work

Each step is one branch and one pull request.

| # | Step | Done when |
|---|---|---|
| 1 | **The interface** (section 3), Postgres behind it. No change in behaviour | **Done**: all existing CDC tests passed |
| 2 | **MySQL replication**, command line and Python. **Done:** speed and values of `mysql-replication`, and reading every value | Every supported type, crashes, writers during the snapshot, tables without a key, cascading foreign keys and an expired log are tested, each ending with `verify` |
| 2b | **The collector and spool**, time left, gap checks, and K29 (the schedule survives a restart) | Killed at every step, disk full, connection cut, files purged while off and while connected: never a gap without an error |
| 3 | **MySQL in the interface**, and `verify` at one moment | The "Coming soon" entries are gone; "time left" is shown with a warning |
| 4 | **SQL Server: copy, verify, Tables page.** First: compare the extension's values with SQL Server's own | Every type matches or is refused |
| 5 | **SQL Server replication.** First: the exact position, and `max_lsn` on a quiet database | As step 2, plus: capture job stopped, clean-up overtakes us, columns added and dropped |
| 6 | MariaDB replication, Azure SQL, RDS | Tested on the real services |

Steps 4 and 5 don't depend on 2 and 3. MySQL goes first because half of it exists, setup changes nothing on the server, and it can be tested now.

**For testing SQL Server** we need Microsoft's Docker image (about 0.5 GB to download), which requires accepting Microsoft's licence terms. Free
for development and testing. It is for x64 only, so Apple silicon has to emulate it. No SQL Server test can run before that.

## 9. Decisions to confirm

1. **DuckDB's `mssql` extension**, with Microsoft's driver as plan B? *Recommended: yes, if step 4's comparison passes.*
2. **Turning CDC on:** the administrator does the database, pg2lake the tables after a confirmation? *Recommended: yes.*
3. **MySQL tables with cascading foreign keys before 9.6:** warn, and take a new snapshot, decided on 2026-12-29. See
   [Cascading foreign keys](#cascading-foreign-keys). pg2lake takes it by itself, at most once an hour per table, and tells the user.
4. **MySQL before SQL Server:** confirmed on 2026-12-29.

**Decided by the user on 2026-12-29, for MySQL:**

- **Reading the binlog:** the `mysql-replication` library, if the test of its speed and values passes. If not, ask before anything else is built.
- **The spool is on this computer's disk for now.** Later: a buffer for slow destinations.
- **Retention:** refuse setup under 24 hours, warn under 7 days.
- **After a gap, never copy again without asking.** The user controls how much load the database gets. The warning must be tested in every
  place it is shown: the page, `cdc status` and `cdc run`.
- **How often changes are applied is set by the user.** Defaults: 60 seconds on local disk, 5 minutes on S3.
- **After a restart of the computer, replication starts again by itself** (K29), before MySQL is released. Changed on 2026-12-29: the
  home page lists what was interrupted and the user chooses what goes on, because passwords aren't saved; starting at boot is
  designed separately (#90). **High priority afterwards:** a
  better solution than a schedule on the user's own computer.

## Sources

- MySQL: [binary log options](https://dev.mysql.com/doc/refman/8.4/en/replication-options-binary-log.html),
  [InnoDB, cascades and replication](https://dev.mysql.com/doc/refman/8.4/en/innodb-and-mysql-replication.html),
  [9.6 release notes](https://dev.mysql.com/doc/relnotes/mysql/9.6/en/news-9-6-0.html),
  [RDS binlog retention](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/mysql-stored-proc-configuring.html),
  [mysql-replication](https://github.com/julien-duponchelle/python-mysql-replication)
- SQL Server CDC: [overview](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/about-change-data-capture-sql-server),
  [enabling](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/enable-and-disable-change-data-capture-sql-server),
  [known issues](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/known-issues-and-errors-change-data-capture),
  [change tables](https://learn.microsoft.com/en-us/sql/relational-databases/system-tables/change-data-capture-tables-transact-sql),
  [editions](https://learn.microsoft.com/en-us/sql/sql-server/editions-and-components-of-sql-server-2022),
  [Azure SQL](https://learn.microsoft.com/en-us/azure/azure-sql/database/change-data-capture-overview),
  [RDS](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Appendix.SQLServer.CommonDBATasks.CDC.html)
- SQL Server drivers: [mssql-extension](https://github.com/hugr-lab/mssql-extension) and its
  [types](https://hugr-lab.com/docs/mssql-extension/next/reading/types/), [mssql-python](https://github.com/microsoft/mssql-python)
