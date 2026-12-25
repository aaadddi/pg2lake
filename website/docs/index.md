title: What is pg2lake?
summary: A tool that copies database tables into fast files for reports, and proves the copies are right.

pg2lake runs on your own computer or server. You connect it to your database and choose some tables. It then does four things:

1. **Copies** the tables into files that are small and quick to read.
2. **Checks** that every row in the copy matches the original.
3. **Updates** the copy as your database changes, and records each change.
4. **Looks after** the files, so they stay quick to read.

You can use it in the browser, from the command line, or from Python.

## Why make a copy?

Postgres stores data **row by row**. That is ideal for an app, which usually needs one customer or one order at a time.

A report is different. "Total sales per month" needs only two columns, but from every row. A row-by-row database has to read a lot of data it doesn't need, on the same machine your app depends on.

The files pg2lake writes are mostly stored **column by column**. A report reads only the columns it needs. Values in one column are also alike, so they compress well and the files are small.

## Where does it fit?

```diagram
your app  ──▶  Postgres  ──▶  pg2lake  ──▶  files  ──▶  reports, dashboards, Python
              (the original)               (the copy)
```

Postgres stays the original, and your app doesn't change. The copy is only for reading.

## Who is it for?

- **App developers and small teams** whose reports slow down the main database.
- **Data engineers** who need tables as Parquet, Iceberg or Delta, with proof that they are correct.
- **Analysts and data scientists** who want to use DuckDB or Python instead of querying the live database.
- **People who run Iceberg tables themselves** and want to know when a table needs attention.

You need to be comfortable with typing a few commands to install it. After that, most things can be done in the browser.

## When should you not use it?

- Your reports are already quick. A copy is one more thing to look after.
- You mostly look up single records. Postgres does that much faster than any file.
- You need the copy in cloud storage today. Only local folders work for now.

## Next step

[Get started](get-started.html) takes you from installing to a checked copy. If a word is new to you, look at [Words explained](words.html).
