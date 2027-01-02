# File formats and table formats

## File formats

`pg2lake convert TABLE --formats parquet,orc,avro,vortex,lance,arrow` (or `all`) writes each table
into `out/<format>/<table>/`, or `<folder>/<format>/<table>/` with `--folder`. Every writer works the same way:

1. DuckDB reads the source through its `postgres` or `mysql` extension (`duck.connect_with_source`).
2. `export.source_query` builds the SELECT: the table, an optional `ORDER BY` (`--sort-by`) and,
   for partitioned Parquet, a helper column `__pg2lake_part` holding the folder value (for
   example the year of `l_shipdate`).
3. The result is streamed as Arrow record batches of 131,072 rows (`formats.BATCH_ROWS`), so a table
   never has to fit in memory. Vortex is the exception in part: it buffers one output file's rows at a time.
4. The writer starts a new file once the current one reaches `--target-file-size` (256 MB by default).
   Files can only roll between batches, so no file is smaller than one batch.
5. Everything is written to a hidden `.<table>.writing-<pid>` folder, then swapped in
   (`formats.write`). A failed or interrupted write leaves the previous copy untouched.
6. `formats.measure` counts data files and metadata files separately, and the conversion is
   recorded in the catalog.

| Format | Writer | Layout | Rolling | DuckDB reads it with |
|---|---|---|---|---|
| Parquet | DuckDB `COPY` (zstd) | columnar | `FILE_SIZE_BYTES`; `PARTITION_BY` for hive folders | `read_parquet` (explicit file list) |
| ORC | `pyarrow.orc.ORCWriter` (zstd) | columnar | stripe size capped at the target, size checked per batch | pyarrow dataset |
| Avro | fastavro (deflate) | row-based | size checked per batch | `read_avro` (avro extension) |
| Vortex | DuckDB `COPY (FORMAT vortex)` | columnar | rows per file estimated from a probe file | `read_vortex` (vortex extension) |
| Lance | `lance.write_dataset` | columnar + versions | `max_bytes_per_file` | lance extension |
| Arrow IPC | `pyarrow.ipc` file (Feather v2, zstd) | columnar | size checked per batch | pyarrow dataset |

Only Parquet can be partitioned. The other formats get the same rows, in the same sort order, without partitioning.

### Type changes

Some types come back different from how they went in. The values are identical (the tests in
`tests/test_formats.py` check every format), but the type is limited by the format or by DuckDB's
reader for it. These changes are listed in `formats.TYPE_CHANGES`:

| Format | Postgres type | Read back as | Why |
|---|---|---|---|
| ORC | `timestamp` / `timestamptz` | nanosecond timestamps | ORC stores nanoseconds |
| Avro | `smallint` | `integer` | Avro has no 16-bit int |
| Avro | `timestamptz` | `timestamp` (UTC) | DuckDB's Avro reader drops the zone |

### Column names

Every format keeps the column names of the source. Avro only allows letters, digits and `_`, so its files use a safe name
(`Order Date` → `Order_Date`), and the field's `pg2lake_name` attribute holds the real one. DuckDB, ClickHouse and Spark
show the real names (`formats.avro_renames`); other tools show the safe ones. Lance refuses a name with a dot and can't
be queried with a double quote in one, and DuckDB's Vortex writer changes a double quote or backslash; `verify` reports both.

### Adding a file format

1. Add a `Format(...)` to `formats.FORMATS` (name, label, layout, extension, how DuckDB reads it).
2. Write `_write_<name>(con, query, dest, target_bytes, partition_col) -> rows`. Stream from
   `_batches(con, query)` and use `_Roller` for numbered files. `dest` does not exist yet.
3. Register the writer in `WRITERS`, and teach `duckdb_source` to read the format.
4. If other engines can read it, add it to `CLICKHOUSE_FORMATS` or to the Spark loaders in
   `query/engines.py`. Otherwise, add a reason to their `*_UNSUPPORTED` dicts.
5. `tests/test_formats.py` round-trips every entry of `FORMATS` automatically. If a type changes,
   add it to `TYPE_CHANGES`.

### Keeping copies in another folder

Chosen on the Convert page, with `--folder`, or with `lake.convert(folder=...)`. The rules are in `copies/destination.py`, and
the path checks shared with replication in `storage/folders.py`.

- The list of copies and the Iceberg metadata stay in `warehouse/`. Everything reads a copy from its recorded location.
- Converting replaces everything at the target, so outside `out/` a place with files this project didn't write is refused.
- Without `--folder`, a copy stays in the folder chosen for it earlier. With another folder, the new copy is used from then
  on and the old files are left where they are.
- Special characters are refused, including `=`: the engines read a folder such as `a=1` as a partition column.
- Spark in Docker can't read copies outside this repository's folders.

### Copies in S3

`s3://bucket/folder` instead of a path. `storage/s3.py` talks to S3 through pyarrow, and `storage/s3_copies.py` puts a copy there and reads it.

- **S3 can't rename**, so a copy can't be swapped in at once. It is written on this computer, uploaded to
  `<folder>/.pg2lake-upload-<id>/`, copied into position inside S3 under new names, and recorded in the catalog. Only then
  are the earlier files deleted. If a step fails, the earlier copy is still complete.
- **Lance** refers to its files by name, so they keep theirs. Its version file goes last: that makes the new copy current.
- The catalog holds each file's name and size (`options["files"]`). Only those are read, and a copy whose files are gone or
  changed is reported instead of queried.
- **Login:** `storage/s3.py` asks the AWS tool (`aws configure export-credentials`) when no keys are set, because pyarrow, DuckDB and Lance
  can't read an `aws login` themselves. Those keys last about 15 minutes: they are renewed in time, and `DuckDBEngine.refresh`
  opens the copies again. One file that takes longer than that to upload fails, and the earlier copy stays.
- pyarrow can leave an empty `folder/` entry in a copy's folder. Readers ignore it.
- Other programs that read the whole folder can see the old and the new files together for the seconds in between.
- **Vortex** is refused: DuckDB's Vortex reader can't take the login. ClickHouse and Spark don't read copies in S3 yet, and
  Iceberg and Delta tables can't be made from them. Iceberg tables in S3 come from replication ([cdc.md](cdc.md)).
- A process that is killed while uploading leaves its `.pg2lake-upload-<id>/` folder, which can be deleted.
- Making a copy needs room for it on this computer, in `warehouse/`, until it is uploaded.

## Table formats

A table format adds metadata (snapshots, file lists, per-file statistics) on top of data files.
pg2lake registers the **existing Parquet copy**, so no data is copied and both table formats
share the same files:

| | Iceberg | Delta Lake | Lance |
|---|---|---|---|
| How | PyIceberg `add_files` | delta-rs `convert_to_deltalake` | a Lance dataset already is one |
| Metadata goes to | `warehouse/<ns>/<table>/metadata/` | `out/parquet/<table>/_delta_log/` | inside `<table>.lance/` |
| Partitioning | reused from the Parquet conversion (`year(l_shipdate)`) | the `__pg2lake_part` hive folders | none |
| Min/max for text columns | yes | no (delta-rs records none) | n/a |

`pg2lake register TABLE --as iceberg,delta` (or the Convert tab) registers the latest Parquet
conversion and records the registration in the catalog.

### Status: when is a registered table safe to query?

`tableformats.status(table, format)` returns one of these states:

| State | Meaning | What happens |
|---|---|---|
| `ok` | every referenced file exists with the recorded size, and points at the current Parquet conversion | queried by every engine |
| `not registered` | no table of that format | not offered |
| `stale` | the Parquet copy was re-converted after registering | left out, with a warning: register again |
| `broken` | data files are missing or have a different size | left out, with a warning: register again |

The `stale` state exists because DuckDB's COPY reuses file names (`data_0.parquet`). After a
re-convert, the old metadata would point at files with the right names but different contents.
Its row counts and min/max would then be wrong, and file skipping could return wrong answers.

Converting to Parquet therefore registers Iceberg and Delta again by itself, if they were registered before
(`tableformats.registered`). A table is only left `stale` if that failed, or if the new copy is in S3. Replicated tables are
left alone. `register` keeps an Iceberg table that the doctor repaired, if it is up to date
([doctor.md](doctor.md#what-happens-to-a-repair-later)).

Re-registering an Iceberg table drops the old table and deletes its metadata folder. That
folder holds metadata only: the data files in `out/` are never touched. Otherwise, the
dropped table's `00001-*.metadata.json` would sit next to the new one, and engines that pick the
highest version number (ClickHouse) could read the old table.

## Reading and type changes per format

| Format | DuckDB reads it via | Type changes on the way back (values identical) |
|---|---|---|
| Parquet | `read_parquet` | none |
| ORC | `pyarrow.dataset` (DuckDB has no ORC reader) | timestamps become nanosecond (`TIMESTAMP_NS`) |
| Avro | `read_avro` | `SMALLINT` → `INTEGER`; `TIMESTAMPTZ` → naive UTC `TIMESTAMP` (DuckDB can't read `local-timestamp-micros`) |
| Vortex | `read_vortex` | none |
| Lance | `lance` extension | none |
| Arrow IPC / Feather | `pyarrow.dataset` (no DuckDB reader) | none |

Timings for ORC and Arrow IPC include pyarrow's scan. Avro write times measure fastavro, which encodes one row
at a time in Python. Files can only roll over between batches (~130k rows), so very small targets give larger files.

## Iceberg and Delta compared

Iceberg and Delta are metadata over the Parquet copy: `pg2lake register` writes no data, and both
point at the very same Parquet files. Both take Parquet only (PyIceberg `add_files` and delta-rs read
Parquet footers). A Lance dataset is already a table format (versions, manifests), so it needs no
registration.

| | Iceberg | Delta Lake |
|---|---|---|
| how | PyIceberg `add_files` | delta-rs `convert_to_deltalake`, in place (like `CONVERT TO DELTA`) |
| metadata lives in | `warehouse/<namespace>/<table>/metadata/` | `_delta_log/` inside the Parquet folder |
| lineitem SF 1 (7 files, partitioned by year) | 5 files, 17.2 KB, 0.48 s | 1 file, 9.0 KB, 0.09 s |
| min/max stats for text columns | yes | **no**: delta-rs records none, so string filters can't skip files |
| read by | DuckDB `iceberg_scan` | DuckDB `delta_scan` |

### Infinite dates, and years outside 1 to 9999

Postgres has `infinity` and `-infinity`, and years from 4713 BC to far after 9999. Parquet stores these dates exactly, but PyIceberg
and delta-rs also record the smallest and largest value of each column, and fail on them. So `copies/date_limits.py` leaves these
two values out for a column that holds such a date: in Iceberg only for the files that have one, in Delta for the whole table.

- **The cost:** queries that filter on that column read those files instead of skipping them. The results are the same.
- **Partitions:** an Iceberg table can't be partitioned by such a column. `register` stops and names it.
- **The latest timestamp** is in the year 294247, where DuckDB's range ends. Postgres goes to 294276; such a value stops the command.

Only DuckDB reads `infinity` as infinity. Tested with a Parquet copy:

| | Infinite date | Infinite timestamp |
|---|---|---|
| DuckDB | `infinity` | `infinity` |
| ClickHouse | the query fails, so `verify` with ClickHouse fails too | shown as the year 9999; `verify` with ClickHouse fails |
| Spark | 5881580-07-11 | the year 294247 |

Re-converting the Parquet copy replaces its files, often under the **same names**, so an earlier
registration's row counts and min/max would describe files that no longer exist (and file skipping
could give wrong answers). `pg2lake catalog`, `verify`, the query runner and the UI check each
registered table: every file must exist with the recorded size, and the registration must point at
the current Parquet conversion. Otherwise the table is shown as stale or broken and left out until
registered again. Dropping an Iceberg table leaves its old metadata files behind (purging would also
delete the shared data), so those are reported as orphans.
