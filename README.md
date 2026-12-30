# pg2lake

Copy your Postgres or MySQL tables into open formats such as Parquet and Iceberg, **prove every row is identical**, and keep
the copies up to date. Run your analytics on the copy instead of on your production database.

[Website and guide](https://aaadddi.github.io/pg2lake/) · [Report a problem](https://github.com/aaadddi/pg2lake/issues/new/choose) · [Contribute](CONTRIBUTING.md) · [Apache 2.0](LICENSE)

![A table's copies in the pg2lake interface](website/assets/screens/storage.webp)

> **This is an alpha.** Try it on a [test database](#try-it-in-five-minutes) first. Copying only reads from your database.
> Replication adds a publication and a replication slot to Postgres: if you set it up and then stop using it, run
> `pg2lake cdc drop`, or Postgres keeps its log until **the disk is full**.

## What works today

| | Postgres | MySQL, MariaDB |
|---|:---:|:---:|
| Copy tables to Parquet, ORC, Avro, Vortex, Lance or Arrow IPC | ✅ | ✅ |
| Make Iceberg and Delta tables from the Parquet copy | ✅ | ✅ |
| Check that every row of a copy is identical | ✅ | ✅ |
| Compare disk use per format | ✅ | ✅ |
| Keep copies in Amazon S3 (not Vortex or Delta) | ✅ | ✅ |
| Find and fix badly laid out Iceberg tables (the doctor) | ✅ | ✅ |
| Keep Iceberg copies up to date, on this computer or in S3 | ✅ | planned |
| See what changed, row by row, and go back to older snapshots | ✅ | planned |
| Time a query on the database and on every copy | ✅ | planned |

Use it from the browser, the command line or Python. Copies can be queried with DuckDB, ClickHouse and Spark; copies in S3
only with DuckDB for now.

## What's next

- [ ] Install from PyPI
- [ ] Iceberg tables in AWS Glue, so Athena, Spark and Snowflake can open them
- [ ] A benchmark on a sample of your data, to choose a format before you copy everything
- [ ] Delta tables in S3
- [ ] Copy into another database: Postgres, MySQL or MongoDB
- [ ] Google Cloud Storage and Snowflake
- [ ] Replication from MySQL: [works from the command line](docs/cdc.md#mysql), not finished

Known problems are listed in [docs/PROJECT.md](docs/PROJECT.md#15-known-issues).

## Try it in five minutes

You need [Docker](https://docs.docker.com/get-started/get-docker/) and [uv](https://docs.astral.sh/uv/). This starts a Postgres
on your computer with about 870,000 rows of test data, so no real database is involved.

```bash
git clone https://github.com/aaadddi/pg2lake.git && cd pg2lake
uv sync
uv run python scripts/test_database.py up
uv run pg2lake ui
```

The last command opens pg2lake in your browser. Choose **New connection**, then **Postgres**, and paste:

```text
postgresql://postgres:pg2lake@127.0.0.1:5433/postgres
```

Open the connection, then start with **Convert** to copy a table, then **Verify** to check the copy.

### Or from the command line

In a new terminal, in the same folder:

```bash
export PG2LAKE_KIND=postgres PG2LAKE_PG_DSN=postgresql://postgres:pg2lake@127.0.0.1:5433/postgres PG2LAKE_PG_SCHEMA=public
```

**1. Copy a table to every format, and prove the copies are identical**

```bash
uv run pg2lake convert orders --formats all
uv run pg2lake verify orders
uv run pg2lake storage orders           # which format is smallest?
```

**2. Make an Iceberg table, and time a query on it and on Postgres**

```bash
uv run pg2lake sync lineitem --partition-by l_shipdate --transform month
uv run pg2lake query "SELECT l_shipmode, sum(l_quantity) FROM lineitem GROUP BY 1 ORDER BY 1"
```

**3. Let the doctor fix its layout.** A file per month is far too many for this little data, so it scores 60 out of 100.

```bash
uv run pg2lake doctor lineitem
uv run pg2lake doctor lineitem --apply
```

**4. Change some rows in Postgres, and see the copy follow**

```bash
uv run pg2lake cdc init customer
docker exec pg2lake-test-postgres psql -U postgres -c "UPDATE customer SET c_acctbal = c_acctbal + 1 WHERE c_custkey <= 100"
uv run pg2lake cdc run --once
uv run pg2lake cdc changes customer     # old and new values
uv run pg2lake verify customer
uv run pg2lake cdc drop                 # stop replicating; the copy stays
```

### Clean up

This deletes the test database. Your copies stay in `pg2lake-data/`, which you can delete yourself.

```bash
uv run python scripts/test_database.py down
```

For MySQL, use `up mysql` and the settings it prints; steps 1 and 3 work the same. `up --scale 1` loads ten times the data. To fill a
database server of your own, run `uv run python scripts/load_tpch_cli.py`: it asks where the data should go and how much you
want. For MongoDB, see `uv run python scripts/load_tpch.py --help`.

## Use your own database

In the browser, run `uv run pg2lake ui` and add a connection with your own address. From the command line:

```bash
uv run pg2lake config --init            # creates pg2lake.toml: put your URL and password there. Git ignores it
uv run pg2lake tables
uv run pg2lake sync orders
```

A copy reads the whole table, so for a busy database, use a replica. More in [docs/configuration.md](docs/configuration.md).

For a database that matters, [create a user for pg2lake](docs/database-user.md) with only the rights it needs.

## How fast, how small?

TPC-H at scale 1 (6 million rows in `lineitem`), on a laptop, each result checked against Postgres:

| | Postgres | Parquet copy, DuckDB |
|---|---:|---:|
| Size of `lineitem`, with indexes | 938.6 MB | **141.5 MB** |
| TPC-H Q6 (sum over one year) | 164 ms | **3.9 ms** |
| Find one order by its indexed key | **0.2 ms** | slower: 5 ms at best |

Postgres wins when you look up single rows, so keep your app on it. [All results](docs/benchmarks.md).

## Documentation

[Commands](docs/commands.md) · [Configuration](docs/configuration.md) · [Database user](docs/database-user.md) · [Interface](docs/interface.md) · [Formats](docs/formats.md) ·
[Replication](docs/cdc.md) · [Verification](docs/verification.md) · [Doctor](docs/doctor.md) · [Engines](docs/engines.md)

## Contribute

Found a bug, or something that stopped you? [Open an issue](https://github.com/aaadddi/pg2lake/issues/new/choose). To change the
code, start with [CONTRIBUTING.md](CONTRIBUTING.md).
