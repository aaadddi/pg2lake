title: Safety and limits
summary: How your data is protected, and what pg2lake can't do yet.

## How your data is protected

**Your database is only read.** Copying, checking and comparing can't change your data. The one exception is [automatic updates](keep-up-to-date.html#what-it-changes-in-your-database), which add a small amount of setup to Postgres when you turn them on. They never change your rows.

**Your data stays with you.** pg2lake runs on your computer and writes to folders you choose. There is no pg2lake server or account.

**Passwords aren't saved.** They aren't in the list of connections or in pg2lake's records. The browser interface forgets them when you reload the page.

**A failed copy doesn't harm the old one.** New files replace the old ones only when they are complete.

## What you should take care of

- **Don't put the interface on a network.** It has no login.
- **Protect the copies like the database.** They hold the same data, without the database's user permissions. Use an encrypted disk for sensitive data.
- **Run `pg2lake cdc drop` when you stop using automatic updates.** Otherwise Postgres keeps its log until the disk is full.
- **Don't move the folders by hand.** The tables store full paths. To change the place, copy again with `--folder`.

## Known limits

### All databases

- Copies go to a local disk. Amazon S3 and Google Cloud Storage aren't supported yet.
- Without automatic updates, every copy reads the whole table again.
- Different tables are copied one after another, so they can come from slightly different moments.
- Dates of `infinity` can't go into every format.
- Repairing a table with the doctor needs enough memory for the whole table.

### MySQL and MariaDB

MySQL support is newer than Postgres support.

- Automatic updates, live queries and benchmarks don't work yet.
- Whole-number columns marked `UNSIGNED` can't go into ORC, Avro or Iceberg.
- `TINYINT(1)` columns become true or false. If yours hold other numbers, they aren't kept, and the check doesn't notice.
- Encryption options in the database address are ignored. Don't connect over a network you don't trust.

### The project itself

- This is version 0.1. Commands and settings may still change.
- **No licence has been chosen yet.** The code is public to read, but ask the author before you use it in your own product.

The [project notes](https://github.com/aaadddi/pg2lake/blob/main/docs/PROJECT.md#15-known-issues) have the full technical list.

## Get help

Something wrong or unclear? [Open an issue on GitHub](https://github.com/aaadddi/pg2lake/issues). Include the command you ran and the message you got, and remove any passwords or private data first.
