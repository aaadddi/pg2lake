# The interface

Start it with `pg2lake ui`.

- **Connections** (the home page): your connections, whether each can be reached, and **New connection**, which asks for the
  type (Postgres or MySQL) and then the URL, password and schema (or database) in a popup. **Test connection** shows what works
  with that login: the network, the login, the server, reading the tables, and replication. It lists what is missing, with the SQL for an
  administrator, and saves and changes nothing. Missing rights for replication are only a warning, because copying tables once doesn't
  need them. An empty database isn't an error, and on Amazon RDS the parameter group is named instead of SQL that Amazon refuses. The list is saved in
  `pg2lake-data/connections.json` without passwords, so you type them again after refreshing the page. **Archive** hides a
  connection until you restore it; its copies stay, and its replication goes on.
- **Interrupted replications** are listed above the connections after a restart of the computer or a crash. Choose which ones go
  on, and type the passwords that are needed ([cdc.md](cdc.md#after-a-restart-of-the-computer)).
- **Open** a connection to get the pages below, starting with an **Overview**. The **Source** box at the top right of
  Overview and Verify shows the database, and switches to another connection without leaving the page. For MySQL,
  the pages that need Postgres say "Coming soon".
- **Tables:** every table with its number of rows and copies ("≈" marks the database's own estimate, used for large tables).
  **Details** opens one: its columns and first rows, which you can hide, and a **query** field. Run the query on the source
  (Postgres or MySQL), on a copy, or on both: then it says whether the results are the same and how long each took. Below
  are the table's copies, each with its folder, files, first rows, and a download in that format. A copy that is out of
  date is explained there, with a button to update it.
- **Replication:** keep Iceberg copies up to date from Postgres's or MySQL's log, on a schedule ([cdc.md](cdc.md)). A table lists every
  replication with its status; open one for its settings, to move it to another folder or to copy its tables again, or make another. The page is the same for both databases. Stopping
  a schedule asks whether to pause or to end the replication, and one that doesn't run is also shown on the home page.
- **History:** what changed in the replicated tables, newest first. Choose a time frame, the type of change, a table or one row.
- **Snapshots:** every capture with its time; open one to see the data as it was, or take one now.
- **Changes:** how much changed, over time and per table. Click through to each change: its time, old and new values, and
  Postgres's own log entry.
- **Query:** run the same SQL on Postgres and on every engine (DuckDB, ClickHouse via chDB, Spark in Docker) × converted copy
  (Iceberg, Delta, Parquet). Pick engines and formats; pairs an engine can't
  read, and formats the table was never copied to, are listed under **Can't run**. Each target runs once as a separate first run, then N timed runs give median, min and p95.
  Every result is compared with Postgres. A table and a chart (median bar, one dot per run, log scale) show the
  timings, and you can view any target's result rows.
- **Storage:** disk use and number of files (data and metadata) per format next to Postgres, for one table or all
  together, as charts and an exact table, with a CSV download.
- **Benchmark:** every example query on every engine × format, or open a saved run. A heatmap shows each pair's median
  against Postgres. Also shown: the fastest pair per query and a format × engine table per query. Downloads:
  `report.md`, `queries.csv`, `storage.csv`, `benchmark.json`.
- **Convert:** convert Postgres tables to Parquet from the UI. For one table, see the copy's rows, data
  files, size, metadata files and size, write time and size compared with Postgres, with charts.
- **Verify:** the source, where each copy is, whether each table's copies were identical when last checked, what was wrong, and every earlier check. To check
  again, choose the copies: those on this computer are chosen at first, and those in S3 only if there are no others.
- The **Convert** page also has a **Table formats** section: Iceberg and Delta state for the table
  (ok / not registered / stale / broken), data and metadata files, versions, register time, and
  Register / Re-register buttons. For a table that table maintenance repaired, the button is "Go back to the Parquet files". The form
  says when a new copy will keep a repaired layout.
- **Table maintenance:** each Iceberg table's health score, checks and recommendations; the files that can be merged, by name; the fix plan and an **Apply** button
  (with a confirmation box), before/after table, earlier fixes, and the file-size histogram.

**S3 is only used when you ask for it.** Opening a page never contacts S3. Copies there are listed as "in S3", and are read
once you open one, choose it for a query, benchmark or check, or turn on the switch on the Storage and Table maintenance pages. If S3
can't be used then, that copy says why, with the S3 login below it. Everything on this computer keeps working. Replication to
S3 goes on by its own schedule.

Only single `SELECT` / `WITH` statements are accepted, and they run read-only in Postgres and MySQL.
