title: Quickstart
summary: Install, export one table, verify it, and query the copy.

## Install

Requires Python 3.12+. Not on PyPI yet, so pip needs Git:

```bash
pip install "pg2lake[all] @ git+https://github.com/aaadddi/pg2lake.git"
```

The base package includes DuckDB, PyIceberg and every format except Lance. Extras: `delta`, `lance`, `clickhouse`, `spark`, `ui`, or `all`.

## Export and verify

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

## Sample data

TPC-H SF1 in a local container. Needs Docker, [uv](https://docs.astral.sh/uv/) and the [DuckDB CLI](https://duckdb.org/docs/installation/).

```bash
git clone https://github.com/aaadddi/pg2lake.git && cd pg2lake && uv sync
docker run -d --name pg -e POSTGRES_PASSWORD=pg -p 5432:5432 postgres:17
PGPASSWORD=pg duckdb < sql/01_load_tpch.sql
docker exec -i pg psql -U postgres < sql/03_postgres_indexes.sql
export PG2LAKE_PG_DSN="postgresql://postgres:pg@localhost:5432/postgres"
uv run pg2lake sync lineitem --partition-by l_shipdate --transform year --sort-by l_shipdate --as all
uv run pg2lake sync orders customer --as all
```

Wait a few seconds after `docker run` for Postgres to accept connections.
