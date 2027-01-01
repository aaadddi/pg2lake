title: Export and layout
summary: Write tables to any supported format, control the file layout, and register Iceberg or Delta metadata.

```bash
pg2lake convert orders customers --formats parquet,orc
pg2lake convert orders --partition-by ordered_on --transform year --sort-by ordered_on
pg2lake register orders --as all
```

## Layout options

| Option | Effect |
|---|---|
| `--target-file-size` | Rolls to a new file at this size. Default `256MB`. Files roll between batches, so very small targets overshoot |
| `--partition-by`, `--transform` | Hive folders by `year`, `month`, `day` or `identity`. Parquet only |
| `--sort-by` | `ORDER BY` before writing, which tightens min/max statistics for file and row-group skipping |
| `--folder` | Destination root. The default is `out/` in the project folder. Also takes [`s3://bucket/folder`](#s3) |

Prefer coarse partitions. TPC-H `lineitem` at SF1 split by month produces 84 files averaging 1.7 MB. By year, it produces 7 files of 20 MB.

## Formats

6,001,215 `lineitem` rows; 938.6 MB in Postgres with indexes.

| Format | Size | Ratio | Write time | Writer |
|---|---|---|---|---|
| Parquet (by year) | 141.5 MB | 6.6× | 2.8 s | DuckDB `COPY`, zstd |
| ORC | 151.4 MB | 6.2× | 5.0 s | pyarrow, zstd |
| Vortex | 160.7 MB | 5.8× | 7.3 s | DuckDB vortex extension |
| Avro | 226.2 MB | 4.2× | 90.2 s | fastavro, deflate |
| Arrow IPC | 228.9 MB | 4.1× | 4.4 s | pyarrow, zstd |
| Lance | 268.4 MB | 3.5× | 4.7 s | pylance |

Avro is slow because fastavro encodes one row at a time in Python.

## Iceberg and Delta

`register` adds metadata over the existing Parquet copy. Both formats share those files.

| | Iceberg | Delta |
|---|---|---|
| Library | PyIceberg `add_files` | delta-rs `convert_to_deltalake` |
| Metadata location | `warehouse/<schema>/<table>/metadata/` | `_delta_log/` in the Parquet folder |
| Min/max for text columns | yes | no, so string predicates can't skip files |

Converting to Parquet again replaces the files, often under the same names. Old metadata would then describe files that no longer exist, and file skipping could return wrong results. pg2lake compares file sizes and conversion IDs, marks such tables `stale` or `broken`, and leaves them out of queries.

That is why `convert` registers Iceberg and Delta again by itself, if they were registered before. If that fails, the new Parquet copy stays and the command says what went wrong. A copy in S3 can't be registered yet, so the existing tables aren't updated then.

After [`doctor --apply`](doctor.html), the next Parquet copy is written in the repaired layout, unless you give `--partition-by` or `--sort-by`, or the source no longer has those columns. `register` keeps an Iceberg table that was repaired and is up to date; `--replace` goes back to the Parquet files.

## S3

```bash
pg2lake s3 login          # once: pick an AWS login, sign in with the browser, or enter a key
pg2lake convert orders --formats all --folder s3://my-bucket/lake
pg2lake verify orders
```

`verify` reads every row back from S3. The web UI has the same sign-in where you choose S3. Credentials come from the `AWS_*` variables, then `[s3]` in the [settings file](commands.html#settings-file), where `s3 login` saves your choice, then the AWS CLI's own login, then the AWS credential chain (`~/.aws`, or the machine's role). Temporary credentials from the CLI are renewed before they expire. Set `endpoint` for an S3-compatible service.

- The bucket must exist, and the credentials need list, read, write and delete.
- Works for Parquet, ORC, Avro, Lance and Arrow IPC, read with DuckDB. Vortex is refused, because DuckDB's Vortex reader can't take the credentials.
- ClickHouse and Spark can't read copies in S3 yet, and Delta tables can't be registered there. For Iceberg in S3, use [CDC](keep-up-to-date.html#s3).
- Each copy is written to local disk first, then uploaded.

## Type mapping

Applied identically in every format, and reported by `convert`:

| Source type | Stored as |
|---|---|
| `uuid`, enum, `time`, `interval`, `bit` | text |
| Arrays, composite types | JSON text |
| `numeric` without a precision | double. **Lossy** past about 15 digits; declare `numeric(p, s)` to keep it exact |
| MySQL unsigned integers | the next larger signed type; 64-bit becomes `decimal(20,0)` |
| MySQL `tinyint(1)`, `boolean` | small integer, since the column can hold values other than 0 and 1 |
| MySQL `timestamp` | UTC |
| MySQL zero dates (`0000-00-00`) | `NULL`, without a warning |

Some formats return a different type for the same value: ORC timestamps come back in nanoseconds, Avro `smallint` as `integer`, and Avro `timestamptz` as a UTC timestamp without a zone.

## Atomicity

Each conversion writes to a hidden sibling folder and swaps it in at the end. A failed run leaves the previous copy in place. A killed process can leave a `.<table>.writing-<pid>` folder behind, which you can delete.

S3 has no rename. The new files are uploaded to a temporary prefix, copied into place under new names and recorded before the old ones are deleted. pg2lake reads only the files it recorded, but other readers that list the prefix can see both sets for a few seconds. A killed process can leave a `.pg2lake-upload-<id>/` prefix behind.

Tables are exported one at a time, not in a shared snapshot, so two tables can reflect different moments. [CDC](keep-up-to-date.html) takes its first snapshot of all tables at one LSN.

## MySQL and MariaDB

```bash
pg2lake convert orders --kind mysql --url "mysql://me@db.example.com:3306/shop?ssl_mode=required" -W
```

`ssl_mode=verify_ca&ssl_ca=/path/ca.pem` also checks the certificate. The host name is never checked, because DuckDB's MySQL reader can't, so `verify_identity` is refused.
