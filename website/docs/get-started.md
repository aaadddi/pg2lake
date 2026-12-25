title: Get started
summary: Install pg2lake, copy your first table, check it, and open the interface.

## What you need

- **Python 3.12 or newer**, and **Git**.
- **A Postgres database** you can read from. No database at hand? Use the [sample data](#try-it-with-sample-data) below.

## 1. Install

```bash
pip install "pg2lake[all] @ git+https://github.com/aaadddi/pg2lake.git"
```

pg2lake isn't on PyPI yet, so this installs it from GitHub. `[all]` includes every feature. It is a large download, because it brings several query engines.

## 2. See your tables

Your database address looks like this: `postgresql://USER@HOST:5432/DATABASE`. Replace the parts in capitals.

```bash
pg2lake tables --url "postgresql://me@localhost:5432/shop" -W
```

`-W` makes pg2lake ask for the password, so it doesn't end up in your command history. Most hosted databases also need `?sslmode=require` at the end of the address.

To avoid typing the address and password each time, keep them in a settings file:

```bash
pg2lake config --init
```

This creates `pg2lake.toml` in the current folder. Open it, remove the `#` in front of `url` and `password`, and fill them in. Then check it with `pg2lake config`, which never shows the password.

**Keep this file private.** If the folder is a Git project, add `pg2lake.toml` to its `.gitignore`.

The rest of this guide assumes you did that, and that you run pg2lake from the same folder.

## 3. Copy a table and check it

```bash
pg2lake sync orders
```

This one command does three jobs: it copies the table to Parquet files, makes an Iceberg table from them, and compares every row with the original. A good result says so:

```text
✓ orders [Parquet]: 3,000,000 rows identical in all 7 columns; 16 totals match Postgres's own.
```

The files are in a new folder called `pg2lake-data`, inside the folder you are in.

> **Busy database?** Copying reads the whole table. For a large production database, point pg2lake at a read replica (a second, read-only server) or run it at a quiet time.

## 4. Open the interface

```bash
pg2lake ui
```

Your browser opens with your connection in the list. Click **Open** to see your tables, their copies, and everything else pg2lake can do. [The interface](interface.html) explains each page.

## 5. Use the copy

The files are yours, and other tools can read them. This asks the copy a question from Python:

```python
import pg2lake

lake = pg2lake.connect("postgresql://me@localhost:5432/shop", password="...")
lake.sql("SELECT status, count(*) AS orders FROM orders GROUP BY status")
```

## Try it with sample data

This starts a throwaway Postgres in Docker and fills it with a standard set of test data. You need [Docker](https://docs.docker.com/get-started/get-docker/), [uv](https://docs.astral.sh/uv/) and the [DuckDB command line](https://duckdb.org/docs/installation/).

```bash
git clone https://github.com/aaadddi/pg2lake.git
cd pg2lake
docker run -d --name pg -e POSTGRES_PASSWORD=pg -p 5432:5432 postgres:17
PGPASSWORD=pg duckdb < sql/01_load_tpch.sql
docker exec -i pg psql -U postgres < sql/03_postgres_indexes.sql
```

Then copy three tables and open the interface:

```bash
export PG2LAKE_PG_DSN="postgresql://postgres:pg@localhost:5432/postgres"
uv sync
uv run pg2lake sync lineitem --partition-by l_shipdate --transform year --sort-by l_shipdate
uv run pg2lake sync orders customer
uv run pg2lake ui
```

The `export` line tells pg2lake where the sample database is. It lasts until you close the terminal window.

## Next steps

- [Keep the copy up to date](keep-up-to-date.html) instead of copying again each time.
- [Choose a format](copy-tables.html#which-format-should-i-choose) that suits your reports.
- [Measure the difference](compare.html) on your own tables.
