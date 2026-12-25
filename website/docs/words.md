title: Words explained
summary: Short, plain meanings for the terms you'll meet in pg2lake.

## Files and tables

**File format**: how data is arranged inside a file. Parquet, ORC, Avro, Vortex, Lance and Arrow are file formats.

**Parquet**: the most widely supported format for analysis. If you don't have a reason to choose another, choose this.

**Table format**: a small set of extra files that turns many data files into one table, with a history. Iceberg and Delta are table formats. They sit on top of Parquet files.

**Iceberg**: an open table format that many data tools can read. pg2lake uses it for copies that stay up to date.

**Metadata**: information about the data, such as which files belong to a table and what range of values each file holds. Tools use it to skip files they don't need.

**Lakehouse**: open files plus table formats, used like a database. It's where the "lake" in pg2lake comes from.

**Partitioning**: splitting a table into folders, for example one per year. A report about 2025 then reads only the 2025 folder.

## Keeping up to date

**Snapshot**: the table exactly as it was at one moment.

**CDC (change data capture)**: copying only what changed, instead of the whole table again.

**WAL (write-ahead log)**: Postgres's own diary. It writes every change there first. pg2lake reads this diary to find out what changed.

**Replication slot**: a bookmark in that diary. Postgres keeps everything after the bookmark until pg2lake has read it.

**LSN**: a position in the diary, like a page number.

**Primary key**: the column that identifies a row, such as an order number.

## Asking questions

**Query**: a question written in SQL, the language databases understand.

**Query engine**: the program that reads files and answers queries. pg2lake works with DuckDB, ClickHouse and Spark.

**DuckDB**: a small, fast engine that runs inside pg2lake. Nothing to set up.

**Median**: the middle value of several runs. Fairer than one run, which can be unusually slow or fast.

**p95**: 95 out of 100 runs were at least this fast. It shows how bad the slow ones are.

## Looking after tables

**Small files problem**: a table stored as very many tiny files. Each has to be opened separately, which is slow on cloud storage.

**Compaction**: joining many small files into a few larger ones.

**Orphan file**: a file left behind that no table uses any more. It only takes up space.
