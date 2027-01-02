title: CLI reference
summary: Commands, options, exit codes and environment variables.

`pg2lake COMMAND --help` lists every option.

## Commands

| Command | What it does |
|---|---|
| `pg2lake tables` | Table sizes in the source and as copies |
| `pg2lake convert TABLE...` | Export to file formats. Alias: `export` |
| `pg2lake register TABLE...` | Iceberg or Delta metadata over the Parquet copy |
| `pg2lake sync TABLE...` | `convert` to Parquet, `register`, `verify` |
| `pg2lake verify [TABLE...]` | Row hashes and aggregates against the source |
| `pg2lake checks [TABLE]` | Earlier results of `verify`, newest first |
| `pg2lake catalog [TABLE]` | Recorded conversions. `--history` for all of them |
| `pg2lake storage [TABLE]` | Bytes and file counts per format |
| `pg2lake query "SQL"` | One query on Postgres and every engine × format |
| `pg2lake bench` | Every preset query, plus storage; writes a report |
| `pg2lake maintenance [TABLE...]` | Layout score, plan and compaction |
| `pg2lake cdc ACTION` | Change data capture, [below](#cdc) |
| `pg2lake s3 login` | Choose the S3 login: `--profile NAME`, `--browser` or `--access-key`. `s3 status s3://bucket/folder` tests it |
| `pg2lake ui` | Local web UI. Extra options go to Streamlit |
| `pg2lake config` | Settings in use, without the password. `--init` creates a [settings file](#settings-file) |

## Connection options

Accepted by every command:

| Option | Meaning |
|---|---|
| `--url` | Connection URL, or a `key=value` string |
| `-W` | Prompt for the password |
| `--schema` | Schema (Postgres, default `public`) or database (MySQL, default from the URL) |
| `--kind` | `postgres` (default) or `mysql` |
| `--home` | Project folder for `out/` and `warehouse/` |

## `convert`, `sync`, `register`

| Option | Meaning |
|---|---|
| `--formats` | `convert` only: `parquet`, the default and only format |
| `--as` | `sync` and `register`: `iceberg`, `delta`, or `all` |
| `--sort-by` | Comma-separated sort columns, or `none` |
| `--partition-by` | Partition column, or `none` |
| `--transform` | `year`, `month` (default), `day` or `identity` |
| `--target-file-size` | Roll to a new file at this size. Default `256MB` |
| `--replace` | `register` only: also replace an Iceberg table that [`maintenance --apply`](maintenance.html) repaired |
| `--folder` | Destination root: a full path, or [`s3://bucket/folder`](copy-tables.html#s3). Default `out/` |

## `query`, `bench`

| Option | Meaning |
|---|---|
| `--targets` | Comma-separated formats, such as `parquet,iceberg`. Default all |
| `--engines` | `duckdb`, `clickhouse`, `spark`, or `all` |
| `--runs` | Timed runs per target. Default 3 for `query`, 5 for `bench` |
| `--no-warmup` | Skip the separate first run |
| `--format` | `query` only: `table`, `markdown`, `json` or `csv` |

## `maintenance`

Its old name, `doctor`, still works for now.

| Option | Meaning |
|---|---|
| `--dry-run` | Print the plan |
| `--apply` | Run the plan |
| `--sort-key` | Column to judge clustering on, and to sort by when rewriting |
| `--retention` | Expire snapshots older than this. Default `5d` |
| `--small-file-size` | Files below this count as small. Default `16MB` |
| `--json` | Machine-readable output |

## `cdc`

| Command | What it does |
|---|---|
| `pg2lake cdc list` | Every replication: tables, destination, status, WAL held |
| `pg2lake cdc check [TABLE...]` | Report prerequisites. Read-only |
| `pg2lake cdc init TABLE...` | Create publication and slot, take the first snapshot |
| `pg2lake cdc run` | Apply changes on the interval. `--once` to catch up and exit |
| `pg2lake cdc status` | LSN positions and WAL held by the slot |
| `pg2lake cdc snapshot` | Take and keep a snapshot. `--name` labels it |
| `pg2lake cdc history` | List snapshots |
| `pg2lake cdc changes TABLE` | List changes. Filter with `--key` or `--snapshot` |
| `pg2lake cdc set` | Changes `--every`, `--retention` and `--history` |
| `pg2lake cdc move --folder PLACE` | Keep the tables in another folder or bucket from now on. `--dry-run`, `--delete-old`, `--every` |
| `pg2lake cdc drop` | Remove the publication and slot; keep the copies |

With [several replications](keep-up-to-date.html#several-replications), add `--replication NAME` to say which.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Success |
| 1 | A mismatch or a failed query (`verify`, `query`, `bench`) |
| 2 | Invalid arguments or input |
| 3 | `verify` couldn't bring a replicated table up to date within `--timeout`. Try again |
| 4 | `verify` found intact copies that are older than their source. Convert again |

## Settings file

`pg2lake config --init` creates `pg2lake.toml` in the current folder. pg2lake reads it from the folder you run it in, or from `PG2LAKE_CONFIG`.

```toml
[source]
kind = "postgres"
url = "postgresql://me@db.example.com:5432/shop"
password = 'no percent-encoding needed'
schema = "public"

[folders]
home = "data"

[s3]                       # pg2lake s3 login fills this in
profile = "work"           # an AWS login in ~/.aws, or access_key_id and secret_access_key

[engines]
spark_url = "sc://localhost:15002"
```

Every key is optional. Relative folders start at the file's own folder. The file's password, schema and folders apply only to its own `url`: connect to another database, and they are ignored. Keep the file out of Git.

## Environment variables

Options win over variables, which win over the settings file.

| Variable | File key | Sets |
|---|---|---|
| `PG2LAKE_PG_DSN` | `url` | `--url` |
| `PG2LAKE_PASSWORD` | `password` | The password. Not used with `--url` |
| `PG2LAKE_KIND` | `kind` | `--kind` |
| `PG2LAKE_PG_SCHEMA` | `schema` | `--schema` |
| `PG2LAKE_HOME` | `home` | `--home` |
| `PG2LAKE_OUT` | `out` | Folder for converted copies |
| `PG2LAKE_WAREHOUSE` | `warehouse` | Folder for Iceberg metadata, the catalogs and the change log |
| `PG2LAKE_SPARK_URL` | `spark_url` | Spark Connect address. Default `sc://localhost:15002` |
| `PG2LAKE_NAMESPACE` | | Iceberg namespace. Default: the schema name |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | `access_key_id`, `secret_access_key`, `session_token` in `[s3]` | S3 credentials. Default: the AWS credential chain |
| `AWS_REGION` | `region` in `[s3]` | S3 region. Default: the bucket's own |
| `AWS_ENDPOINT_URL_S3` | `endpoint` in `[s3]` | URL of an S3-compatible service |
| `PG2LAKE_CONFIG` | | Path of the settings file |

For Postgres, `PGPASSWORD` and `~/.pgpass` work as they do for `psql`.
