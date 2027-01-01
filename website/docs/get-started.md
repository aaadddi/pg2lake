title: Get started
summary: Try it on a test database first, then on your own.

## Test database

Try pg2lake without touching a real database. You need [Docker](https://docs.docker.com/get-started/get-docker/) and [uv](https://docs.astral.sh/uv/). This starts a Postgres on your computer, with about 870,000 rows:

```bash
git clone https://github.com/aaadddi/pg2lake.git && cd pg2lake
uv sync
uv run python scripts/test_database.py up
uv run pg2lake ui
```

In the browser, choose **New connection**, then **Postgres**, and paste:

```text
postgresql://postgres:pg2lake@127.0.0.1:5433/postgres
```

The same from the command line:

```bash
export PG2LAKE_KIND=postgres PG2LAKE_PG_DSN=postgresql://postgres:pg2lake@127.0.0.1:5433/postgres PG2LAKE_PG_SCHEMA=public
uv run pg2lake convert orders --formats all
uv run pg2lake verify orders
```

The database is also set up for [replication](keep-up-to-date.html). `up mysql` starts MySQL 8.4 instead, `up --scale 1` loads ten times the data, and `down` deletes the database.

## Install

pg2lake isn't on PyPI yet. This installs it from GitHub, with a Python version that fits:

```bash
uv tool install --python 3.12 "pg2lake[all] @ git+https://github.com/aaadddi/pg2lake.git"
```

To use it from your own Python code, install the same package with pip, on Python 3.12 or newer:

```bash
pip install "pg2lake[all] @ git+https://github.com/aaadddi/pg2lake.git"
```

The base package includes DuckDB, PyIceberg and every format except Lance. Extras: `delta`, `lance`, `clickhouse`, `spark`, `ui`, or `all`.

## Use your own database

For Amazon, see [Amazon RDS and Aurora](amazon-rds.html).

Exports are read-only, but they scan the whole table. For a busy primary, use a replica.

Put the connection in a [settings file](commands.html#settings-file):

```bash
pg2lake config --init
```

This creates `pg2lake.toml` in the current folder, readable only by you. Uncomment and fill in `url` and `password`, and keep the file out of Git. Then:

```bash
pg2lake config
pg2lake tables
pg2lake sync orders --partition-by ordered_on --transform year --sort-by ordered_on
```

`pg2lake config` prints the settings in use without the password. To skip the file, pass `--url` and `-W`, which prompts for the password. `PGPASSWORD` and `~/.pgpass` work as well.

`sync` writes Parquet, registers an Iceberg table over the same files, and verifies both:

```text
✓ orders → parquet in 1.3s
   rows          3,000,000
   Postgres size 295.1 MB (table 190.1 MB)
✓ registered orders as Iceberg (metadata only, no data copied)
✓ orders [Iceberg (Parquet)]: 3,000,000 rows identical in all 7 columns; 16 totals match Postgres's own.
✓ orders [Parquet]: 3,000,000 rows identical in all 7 columns; 16 totals match Postgres's own.
```

If the source changed between the export and the check, `verify` says that the source changed and the copy is intact. For a table that keeps changing, use [replication](keep-up-to-date.html): `verify` then compares both sides at the same moment.

## Query the copy

```python
import pg2lake

lake = pg2lake.connect("postgresql://me@db.example.com:5432/shop", password="...")
lake.sql("SELECT status, sum(total) FROM orders GROUP BY status", target="iceberg")
```

Any other engine can read the files directly. The Parquet folder is `out/parquet/orders/` in the project folder, and the Iceberg metadata path is printed by `register`.

## Compare with Postgres

```bash
pg2lake query "SELECT status, sum(total) FROM orders GROUP BY status" --runs 5
pg2lake ui
```
