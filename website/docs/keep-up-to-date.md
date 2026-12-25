title: Keep copies up to date
summary: Copy once, then let pg2lake apply every change from Postgres, and look up any change later.

This is called change data capture, or CDC. After the first copy, pg2lake reads Postgres's own log of changes and applies them to an Iceberg copy. It doesn't read the whole table again.

It works for **Postgres**, writing to **Iceberg** tables in a **local folder**.

## Before you start

Postgres must be set to record enough detail in its log. Ask pg2lake to look. This changes nothing:

```bash
pg2lake cdc check orders
```

It lists what is ready and what is missing. The two most common things to fix:

- **`wal_level` must be `logical`.** Change it with the command below, then restart Postgres. Hosted databases have a setting for it.
- **Your user needs permission to replicate**, and must own the tables.

```sql
ALTER SYSTEM SET wal_level = 'logical';
```

Your tables **don't need a primary key**.

## Set it up

In the interface, open **Replication** and follow the steps. Or use the command line:

```bash
pg2lake cdc init orders customers --every 60s
```

This makes the first copy. Then start the updates, and leave this running:

```bash
pg2lake cdc run
```

To catch up just once, for example from your own scheduler, use `pg2lake cdc run --once`.

If you start the schedule in the browser, it keeps running after you close the page. It doesn't start again by itself after the computer restarts.

> **If you stop using it, run `pg2lake cdc drop`.** Postgres keeps its log until pg2lake has read it. If nobody reads it, the log grows until the disk is full. `drop` tells Postgres to stop waiting. Your copies stay.

## What it changes in your database

Setting up is the only time pg2lake writes to your database, and it never touches your data. It adds:

- a **publication**: the list of tables to follow;
- a **replication slot**: a bookmark for how far pg2lake has read;
- for tables without a usable key, a setting that makes Postgres log complete rows. Postgres's log grows a little faster with it.

`pg2lake cdc drop` removes the first two and puts the setting back.

## See what changed

The **Changes** page shows how many rows were added, changed and removed. Click through to a single change:

![The Changes page: 1,200 rows inserted, 451 updated and 81 deleted, with a chart over time and a table per database table.](../assets/screens/changes.webp)

For each change you see:

- when it happened, by Postgres's clock;
- the old and the new values;
- the original entry from Postgres's log, as proof.

On the command line, this shows the history of order 42:

```bash
pg2lake cdc changes orders --key 42
```

```text
2026-12-25 14:17:57 IST  update    key {'id': '42'}  transaction 805
    status: 'shipped' -> 'returned'
    quantity: '2' -> '1'
```

## Go back to an earlier moment

A snapshot is your tables as they were at one moment. pg2lake takes one each time it finds changes. You can also take one yourself, for example before a big import:

```bash
pg2lake cdc snapshot --name "before import"
```

Open the **Snapshots** page to see the data as it was.

![The Snapshots page: a list of four snapshots with their time and number of changes, one of them named Before the sale.](../assets/screens/snapshots.webp)

| What | Kept for | Change it with |
|---|---|---|
| Data of automatic snapshots | 1 hour | `--retention` |
| Data of your own snapshots | Until you delete them | |
| The list of snapshots and changes | 30 days | `--history` |

```bash
pg2lake cdc set --every 15m --retention 1d --history 90d
```

> **Deleted data stays in the history.** If a customer is deleted in Postgres, their old values remain in the change history until its time is up. Choose a shorter `--history` if personal data must go sooner.

## If something goes wrong

**The computer crashed.** Start it again. Each table remembers how far it got, so nothing is missed or applied twice.

**The structure of a table changed.** If someone adds or renames a column, updates stop with a message instead of guessing. Set it up again with `pg2lake cdc drop`, then `pg2lake cdc init orders --replace`.

**The disk with the copies is missing.** Updates wait, and Postgres keeps its log meanwhile. They continue when the disk is back.

## What it can't do yet

- Write to Amazon S3 or Google Cloud Storage, or read changes from MySQL.
- Follow partitioned tables, tables with generated columns, or a few column types such as `interval` and ranges. `cdc check` tells you.
- Change part of a file. One changed row means one file is written again, so updates spread over a huge table take more work.
