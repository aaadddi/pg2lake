# Configuration

How to connect to your database, the settings file, the environment variables, S3 and Spark.

## Connect to your database

Postgres and MySQL both work, local or cloud. From the command line (`-W` asks for the password, so it stays
out of your shell history):

```bash
pg2lake tables  --url "postgresql://me@db.example.com:5432/shop?sslmode=require" -W
pg2lake convert orders --formats all --url "postgresql://me@db.example.com:5432/shop" -W
pg2lake storage orders --url "postgresql://me@db.example.com:5432/shop"
pg2lake ui      # click New connection to start

# MySQL (or MariaDB): --kind picks the source, and the URL names the database
pg2lake tables --kind mysql --url "mysql://me@db.example.com:3306/shop?ssl_mode=required" -W
```

Which rights the user needs, and how to create one: [Create a database user](database-user.md).

To avoid repeating `--url` and `-W`, put them in a settings file: see [Settings file](#settings-file). `PGPASSWORD`
and `~/.pgpass` work as they do for `psql` (Postgres only). `--schema` picks a schema (Postgres) or database
(MySQL) other than `public`, or than the one in a MySQL URL.

For MySQL, `ssl_mode=required` insists on encryption, and `ssl_mode=verify_ca&ssl_ca=/path/to/ca.pem` also checks the
server's certificate. The host name is never checked (DuckDB's MySQL reader can't), so `verify_identity` is refused.
An option pg2lake doesn't know is an error, never ignored.

Live SQL (Query and Benchmark) still only runs against Postgres today; Convert, Register, Verify, Storage
and the pg2lake catalog work the same for either kind.

From Python:

```python
import pandas as pd
import pg2lake

lake = pg2lake.connect("postgresql://me@db.example.com:5432/shop", password="...", schema="public")
lake.tables()
lake.convert("orders", formats="all")
lake.register("orders")                                  # Iceberg + Delta over the Parquet copy
pd.DataFrame(lake.storage("orders"))                     # bytes and files per format, vs Postgres
lake.verify("orders")                                    # is every copy identical, row by row?
lake.query("SELECT count(*) FROM orders")                # same SQL on Postgres and every copy
```

- **Postgres is only read.** Every connection is read-only. A conversion does scan the whole table, so for a busy
  production database, point pg2lake at a replica.
- **Passwords are not stored** or shown: not in the catalog, the logs or the UI, which keeps them in the browser session.
- **Each database has its own folder**, `pg2lake-data/<host>-<db>-<schema>-<id>/`, or the one you pass as `--home`.
  pg2lake refuses to write a second database into a folder that already holds another one's copies.
  It recognises a database by an id made from its kind, address and schema, saved in the folder's `warehouse/pg2lake.db`.
- **MySQL booleans stay small integers** (`tinyint(1)` can hold more than 0 and 1), `timestamp` values are stored in
  UTC, and zero dates (`0000-00-00`) become NULL.
- **Unsigned integers (MySQL) become the next larger signed type**, because ORC, Avro and Iceberg have no unsigned ones.
- **Types every format can't store become text**, the same way in every copy, and the conversion says so: uuid, enum,
  time and interval become text; arrays become JSON text. A `numeric` with no precision becomes a double (about 15
  digits), which is the one change that can lose digits: declare a precision (`numeric(20, 4)`) to keep it exact.
- **`verify` compares every row, in all columns,** and reports how many differ, with an example row from each side.
  A replicated table can be checked while the application writes: both sides are read at the same moment.

## Settings file

Settings can live in a file, `pg2lake.toml`, so passwords and addresses stay out of your code and shell history:

```bash
pg2lake config --init     # creates pg2lake.toml in the current folder, readable only by you
pg2lake config            # shows the settings in use, without the password
```

```toml
[source]
kind = "postgres"                                   # or "mysql"
url = "postgresql://me@db.example.com:5432/shop"
password = 'as it is, no percent-encoding'
schema = "public"

[folders]                                           # relative paths start at this file's folder
home = "data"                                       # or out and warehouse separately

[s3]                                                # for copies in S3; leave out to use ~/.aws
access_key_id = "..."
secret_access_key = '...'

[engines]
spark_url = "sc://localhost:15002"
```

Every line is optional. **Keep the file out of Git**: this repository ignores it, and yours should too. The file's password
is only used with the file's own `url`: with another database, its password, schema and folders are left out.

Each setting also has an environment variable, for servers and CI. An option such as `--url` wins over a variable, which
wins over the file.

| Variable | In the file | |
|---|---|---|
| `PG2LAKE_CONFIG` | | the settings file to use [`./pg2lake.toml`] |
| `PG2LAKE_KIND` | `kind` | `postgres` or `mysql` [`postgres`] |
| `PG2LAKE_PG_DSN` | `url` | URL or `host=... dbname=...` string; there is no default |
| `PG2LAKE_PASSWORD` | `password` | the password, if it isn't in the URL; not used with `--url` |
| `PG2LAKE_PG_SCHEMA` | `schema` | schema (Postgres) [`public`] or database (MySQL) [the one in the URL] |
| `PG2LAKE_HOME` | `home` | folder that holds `out/` and `warehouse/` [`pg2lake-data/<database>/`; the current folder for the local sample database] |
| `PG2LAKE_OUT` | `out` | where converted copies are written, one folder per format [`out/` in `home`] |
| `PG2LAKE_WAREHOUSE` | `warehouse` | Iceberg warehouse, Iceberg SQLite catalog and the pg2lake catalog [`warehouse/` in `home`] |
| `PG2LAKE_NAMESPACE` | | Iceberg namespace [same as the schema] |
| `PG2LAKE_SPARK_URL` | `spark_url` | Spark Connect server [`sc://localhost:15002`] |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | the same in `[s3]`, in lower case without `AWS_` | S3 login [what AWS's own tools use: `~/.aws`, or the role of the machine] |
| | `profile` | name of an AWS login in `~/.aws` to use instead of a key; `pg2lake s3 login` sets it |
| `AWS_REGION` | `region` | S3 region [the bucket's own] |
| `AWS_ENDPOINT_URL_S3` | `endpoint` | address of an S3 service other than AWS, such as `https://minio.example.com:9000` |

## Copies in S3

```bash
pg2lake convert orders --formats all --folder s3://my-bucket/lake
pg2lake verify orders            # reads every row back from S3
```

The bucket must exist, and the login must be allowed to list, read, write and delete files in that folder. This works for
Parquet, ORC, Avro, Lance and Arrow IPC, read with DuckDB. Vortex and Delta in S3, and reading there with ClickHouse or Spark,
aren't supported yet. It is tested with AWS and with an S3-compatible server.

Iceberg tables in S3 come from replication, which also keeps them up to date ([cdc.md](cdc.md), "In S3"):

```bash
pg2lake cdc init orders --folder s3://my-bucket/lake
pg2lake cdc run                  # every 5 minutes, until stopped
```

### Signing in to S3

In the interface, choose Amazon S3 (or type an `s3://` folder on the Convert page): **S3 login** lets you pick an AWS login of
this computer, sign in with AWS in the browser, or enter an access key. On the command line:

```bash
pg2lake s3 login                              # asks which login to use
pg2lake s3 login --profile work               # an AWS login of this computer; opens the browser if it has ended
pg2lake s3 login --browser                    # sign in with AWS in the browser
pg2lake s3 login --access-key                 # asks for the key, so it stays out of your shell history
pg2lake s3 status s3://my-bucket/lake         # which login is used, and whether pg2lake can write there
```

Both save the choice under `[s3]` in `pg2lake.toml` in the folder pg2lake was started in, so they share it, and scheduled
replication uses it too. An access key is stored there as plain text, in a file only you can read: keep it out of Git.
Signing in with the browser needs [AWS's command line tool](https://aws.amazon.com/cli/), ends after some hours, and opens the
browser of the computer pg2lake runs on. pg2lake asks the tool for a new key before the current one ends.

The first of these that is there is used: `AWS_ACCESS_KEY_ID`; `profile` in `pg2lake.toml`; a key in `pg2lake.toml`; the login of
AWS's own tool (`AWS_PROFILE`, or the default one); the role of the machine. If the chosen `profile` has ended, pg2lake says so and
never uses another login instead.

## Spark (Docker)

```bash
docker compose up -d spark      # from the repository root; the first start downloads the Iceberg/Delta/Avro jars
```

pg2lake finds it at `sc://localhost:15002` (or at `spark_url` in `pg2lake.toml`) and adds it as an engine; without it,
Spark is simply not offered. The container mounts `out/` and `warehouse/` read-only at the same absolute paths,
because Iceberg metadata stores absolute file paths. `pg2lake-data/` is mounted too; copies elsewhere aren't visible to Spark.
