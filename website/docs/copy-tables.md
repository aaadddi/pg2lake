title: Copy your tables
summary: Choose tables, a format and a folder. pg2lake reads your database and writes the files.

## Make a copy

```bash
pg2lake convert orders customers
```

That writes Parquet files. To choose other formats, list them, or use `all`:

```bash
pg2lake convert orders --formats parquet,orc
```

In the interface, use the **Convert** page.

If a copy fails halfway, your previous copy stays as it was. New files only replace the old ones once they are complete.

## Which format should I choose?

**Start with Parquet.** It is the default, it is small, and nearly every data tool reads it. Iceberg and Delta tables also need it.

| Format | Choose it when |
|---|---|
| Parquet | You want one safe choice for reports |
| ORC | Your other tools already use ORC, such as Hive |
| Avro | Another system asks for it. It is slow to write and to query |
| Vortex | You want the fastest DuckDB queries and don't need other engines |
| Lance | You work with machine learning tools that use Lance |
| Arrow IPC | You load data straight into Python or R |

This is how much space 6 million order lines took. In Postgres, with indexes, they took 938.6 MB.

| Format | Size | Compared with Postgres | Time to write |
|---|---|---|---|
| Parquet | 141.5 MB | 6.6 times smaller | 2.8 s |
| ORC | 151.4 MB | 6.2 times smaller | 5.0 s |
| Vortex | 160.7 MB | 5.8 times smaller | 7.3 s |
| Avro | 226.2 MB | 4.2 times smaller | 90.2 s |
| Arrow IPC | 228.9 MB | 4.1 times smaller | 4.4 s |
| Lance | 268.4 MB | 3.5 times smaller | 4.7 s |

## Turn it into a table

A folder of Parquet files is just files. Iceberg and Delta add the information that makes them a proper table for other tools:

```bash
pg2lake register orders --as all
```

This doesn't copy your data again. Both use the Parquet files you already have.

If you copy the table to Parquet again, the old Iceberg or Delta table no longer fits the new files. pg2lake notices, stops using it, and asks you to register it again.

## Copy, register and check in one go

```bash
pg2lake sync orders
```

`sync` makes the Parquet copy, registers it as an Iceberg table, and [checks every row](check-copies.html).

## Arrange the files for your reports

Two choices make reports faster. Both are optional.

**Sort** by the column your reports filter on most. Similar values then sit together, and a report can skip the rest:

```bash
pg2lake convert orders --sort-by ordered_on
```

**Partition** a large table by date, so each year, month or day gets its own folder. This works for Parquet:

```bash
pg2lake convert orders --partition-by ordered_on --transform year
```

Don't split too finely. A small table split by month gives you many tiny files, which is worse than not splitting at all. If in doubt, use `year`, or leave it out. [The doctor](doctor.html) tells you if you went too far.

pg2lake starts a new file at about 256 MB. Change that with `--target-file-size`.

## Choose the folder

Copies go into `pg2lake-data`, with a separate folder for each database. To put them somewhere else, such as another disk:

```bash
pg2lake convert orders --folder /Volumes/Data/copies
```

## Values that are stored differently

Files support fewer kinds of values than Postgres does. pg2lake converts these, and tells you when it does:

| In Postgres | In the copy |
|---|---|
| `uuid`, `enum`, `time`, `interval` | Text |
| Lists (arrays) and composite types | Text in JSON form |
| `numeric` without a fixed size | A decimal number with about 15 digits |

> **Only the last one can lose anything.** If you store very long numbers, give the column a fixed size, such as `numeric(20, 4)`. It is then copied exactly.

## Keep copies in Amazon S3

Give a bucket and a folder instead of a path:

```bash
pg2lake convert orders --formats all --folder s3://my-bucket/lake
pg2lake verify orders
```

`verify` reads every row back from S3 and compares it with your database.

The bucket must already exist. If you use Amazon's own tools on this computer, pg2lake uses the same login. Otherwise, add your keys to the [settings file](commands.html#settings-you-can-store):

```toml
[s3]
access_key_id = "..."
secret_access_key = '...'
```

For another service that works like S3, add its address as `endpoint`. This works for Parquet, ORC, Avro, Lance and Arrow files. See the [limits](safety-and-limits.html#known-limits).

## Copy from MySQL or MariaDB

Add `--kind mysql`, and name the database with `--schema`:

```bash
pg2lake convert orders --kind mysql --url "mysql://me@localhost:3306" --schema shop -W
```

MySQL support is newer. Copying, checking and comparing sizes work. Automatic updates and live query comparisons don't yet. See [the limits](safety-and-limits.html#mysql-and-mariadb).
