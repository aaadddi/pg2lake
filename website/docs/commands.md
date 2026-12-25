title: Commands
summary: Every pg2lake command, its main options, and the settings you can store.

Add `--help` to any command to see all its options, for example `pg2lake convert --help`.

## All commands

| Command | What it does |
|---|---|
| `pg2lake tables` | Lists your tables, with their size in the database and as a copy |
| `pg2lake convert TABLE...` | Copies tables into files. `export` is the same command |
| `pg2lake register TABLE...` | Makes an Iceberg or Delta table from the Parquet copy |
| `pg2lake sync TABLE...` | Copies to Parquet, registers and checks, in one go |
| `pg2lake verify [TABLE...]` | Compares every copy with the original, row by row |
| `pg2lake catalog [TABLE]` | Lists the copies you have made |
| `pg2lake storage [TABLE]` | Shows size and number of files for each format |
| `pg2lake query "SQL"` | Runs one question on Postgres and every copy |
| `pg2lake bench` | Runs all example questions and writes a report |
| `pg2lake doctor [TABLE...]` | Scores the health of Iceberg tables, and fixes them |
| `pg2lake cdc ACTION` | Keeps copies up to date: see [below](#keeping-copies-up-to-date) |
| `pg2lake ui` | Opens the interface in your browser |
| `pg2lake config` | Shows the settings in use. `--init` creates the [settings file](#settings-you-can-store) |

## Choosing the database

These work with every command:

| Option | Meaning |
|---|---|
| `--url` | The database address |
| `-W` | Ask for the password |
| `--schema` | The schema to use (Postgres; `public` if you leave it out), or the database (MySQL) |
| `--kind` | `postgres`, the default, or `mysql` |
| `--home` | The folder for copies and pg2lake's own records |

## Copying

For `convert` and `sync`:

| Option | Meaning |
|---|---|
| `--formats` | `convert` only: `parquet`, `orc`, `avro`, `vortex`, `lance`, `arrow`, or `all` |
| `--as` | `sync` and `register`: `iceberg`, `delta`, or `all` |
| `--sort-by` | Columns to sort by, separated by commas |
| `--partition-by` | A date column to split the files by |
| `--transform` | How finely to split: `year`, `month`, `day`, or `identity` (one folder per value) |
| `--target-file-size` | Start a new file at this size. The default is `256MB` |
| `--folder` | Where to keep the copies: a full path, or [`s3://bucket/folder`](copy-tables.html#keep-copies-in-amazon-s3) |

## Comparing

For `query` and `bench`:

| Option | Meaning |
|---|---|
| `--targets` | Which copies to use, such as `parquet,iceberg` |
| `--engines` | `duckdb`, `clickhouse`, `spark`, or `all` |
| `--runs` | How often to run each question |
| `--format` | `query` only: `table`, `markdown`, `json` or `csv` |

## The doctor

| Option | Meaning |
|---|---|
| `--dry-run` | Show the repair without doing it |
| `--apply` | Do the repair |
| `--sort-key` | The column your searches use most |
| `--retention` | Remove versions older than this. The default is `5d` |
| `--json` | Output for scripts |

## Keeping copies up to date

| Command | What it does |
|---|---|
| `pg2lake cdc check [TABLE...]` | Is Postgres ready? Changes nothing |
| `pg2lake cdc init TABLE...` | Sets it up and makes the first copy |
| `pg2lake cdc run` | Applies changes again and again. `--once` for a single time |
| `pg2lake cdc status` | How far along it is, and how much log Postgres is keeping |
| `pg2lake cdc snapshot` | Takes a snapshot now. `--name` gives it a name |
| `pg2lake cdc history` | Lists snapshots |
| `pg2lake cdc changes TABLE` | Lists changes. `--key` shows one row only |
| `pg2lake cdc set` | Changes `--every`, `--retention` and `--history` |
| `pg2lake cdc drop` | Stops, and removes what `init` added to Postgres |

## In scripts

- `verify`, `query` and `bench` end with exit code 1 if anything doesn't match.
- A mistake in the command itself ends with exit code 2.

## Settings you can store

Keep them in a file called `pg2lake.toml`, in the folder you run pg2lake from. `pg2lake config --init` creates it. It can hold your password, so don't share it or add it to Git.

```toml
[source]
kind = "postgres"
url = "postgresql://me@localhost:5432/shop"
password = 'your password'

[folders]
home = "data"
```

Each setting can also be an environment variable. An option you type wins over a variable, and a variable wins over the file.

| Variable | In the file | Same as |
|---|---|---|
| `PG2LAKE_PG_DSN` | `url` | `--url` |
| `PG2LAKE_PASSWORD` | `password` | The password. Not used with `--url` |
| `PG2LAKE_KIND` | `kind` | `--kind` |
| `PG2LAKE_PG_SCHEMA` | `schema` | `--schema` |
| `PG2LAKE_HOME` | `home` | `--home` |
| `PG2LAKE_OUT` | `out` | Folder for the copies only |
| `PG2LAKE_WAREHOUSE` | `warehouse` | Folder for Iceberg tables and pg2lake's own records |
| `PG2LAKE_NAMESPACE` | | The group name for Iceberg tables. The default is the schema's name |
| `PG2LAKE_SPARK_URL` | `spark_url` | Address of a Spark server |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | `access_key_id`, `secret_access_key` under `[s3]` | The S3 login |
| `AWS_REGION` | `region` under `[s3]` | The S3 region. Found by itself for Amazon |
| `AWS_ENDPOINT_URL_S3` | `endpoint` under `[s3]` | Address of an S3 service other than Amazon |
| `PG2LAKE_CONFIG` | | Another settings file to use |

The password in the file is only used with the address in the file. If you give another address, pg2lake ignores the file's password, schema and folders.

For Postgres passwords, `PGPASSWORD` and the `~/.pgpass` file work as they do for `psql`.
