# Testing CDC with the sandbox

`scripts/cdc_sandbox.py` starts a disposable Postgres 17 in Docker and writes to it like a busy application, so
[CDC](cdc.md) can be tested without touching a real database. It only ever writes to its own container
(`pg2lake-cdc-sandbox`, port 55432).

## A complete test

```bash
uv run python scripts/cdc_sandbox.py up
uv run python scripts/cdc_sandbox.py load --rows 2000000

export PG2LAKE_PG_DSN=postgresql://postgres:sandbox@localhost:55432/postgres PG2LAKE_PG_SCHEMA=shop
uv run pg2lake cdc init customers orders order_items events documents --every 5s
uv run pg2lake cdc run                                   # leave running; use a second terminal for the rest

uv run python scripts/cdc_sandbox.py run --ops 20000 --duration 60 --check-wal
uv run pg2lake verify --engines duckdb                   # once `cdc run` reports no more changes

uv run pg2lake cdc drop && uv run python scripts/cdc_sandbox.py down
```

`verify` compares with the live tables, so it fails while changes are still waiting. That is also a quick way to see that
the test can fail. Use `--engines duckdb`: ClickHouse's `SUM` of a `bigint` overflows on the extreme values in `events.big`,
which `verify` reports as a difference although the rows are identical.

## Choosing the load

| Option of `run` | |
|---|---|
| `--ops 10000 --duration 60` | that many operations in that many seconds |
| `--rate 500 --duration 0` | operations per second; 0 = until Ctrl-C |
| `--mix insert=45,update=35,delete=10,read=10` | share of each kind of operation |
| `--tables orders=3,events=1` | which tables, and their share |
| `--pattern burst` | 2 s at 5x the rate, then 8 s quiet |
| `--workers 8`, `--max-tx 5` | parallel connections; operations per transaction |
| `--hot 20` | % of updates and reads that hit the same 10 rows |
| `--rollback 2` | % of transactions rolled back: a consumer must never see these |
| `--chaos big-tx,pk-update,truncate,add-column` | one-off events halfway through |
| `--check-wal` | compare the committed counts with Postgres's own logical decoding |
| `--report FILE` | committed changes per table, and log positions, as JSON |

One operation is one row. `--seed` repeats the random values, but not the timing between workers.

`load --rows N` adds N rows shared between the tables (`--tables` sets the shares). `load --tpch SCALE` creates the eight
TPC-H tables in schema `tpch`; `run` doesn't write to them, so they only test the first snapshot. On tables of more than
200,000 rows, `run` changes a sample of the rows.

## The tables (schema `shop`)

| Table | Tests |
|---|---|
| `customers` | uuid, text arrays, jsonb, dates, time zones, values set to NULL |
| `orders` | enum, exact decimals |
| `order_items` | a two-column primary key |
| `events` | bytea, real, double, smallint, the largest bigints, time, inet |
| `documents` | large (TOAST) values that most updates don't touch |
| `audit_log` | no primary key, and an interval: `pg2lake cdc` must refuse it |

Text includes quotes, backslashes, newlines, emoji and empty strings. `add-column` changes `orders`, which `pg2lake cdc`
answers by stopping with an error, by design. There are no foreign keys, so an order can be deleted while its items stay.
