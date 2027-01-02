# Development

For people who want to change pg2lake. [CONTRIBUTING.md](../CONTRIBUTING.md) has the steps from idea to pull request, and
[PROJECT.md](PROJECT.md) explains how everything works.

## Project layout

```
src/pg2lake/
  api.py        the Python API: pg2lake.connect() and Lake
  formatting.py times, sizes and counts as text
  connection/   settings, pg2lake.toml, the saved connections, DuckDB connections
  sources/      one folder per database: postgres/ (psycopg), mysql/ (through DuckDB); queries on a source
  storage/      where files live: a local folder or S3
  copies/       source → any format, Iceberg / Delta registration, the catalog, size and files per format
  verify/       row-by-row check of a copy, its fingerprint, saved results
  query/        DuckDB, ClickHouse and Spark; one query everywhere, compared and timed; presets, benchmarks
  maintenance/  table health score, and applying its fixes
  cdc/          replication from Postgres's log to Iceberg (docs/cdc.md)
  cli/          the pg2lake command: one file per group of commands
  ui/           the Streamlit interface: app.py (menu), views/ (one file per page), parts/ (shared pieces)
docs/           architecture, formats, engines, verification
docker-compose.yml  Spark Connect server (optional engine)
website/        homepage and user guide for GitHub Pages (docs/*.md, put into layout.html by build.py)
tests/          pytest (`uv run pytest`)
sql/            setup scripts (sample data, Postgres indexes)
scripts/        test_database.py (a test Postgres or MySQL in Docker), load_tpch.py (test data for any supported
                database), load_tpch_cli.py (the same two, but it asks for everything), cdc_sandbox.py (a busy test Postgres),
                ci_summary.py (the summary of a test run on GitHub)
```

## Run it and test it

```bash
uv sync
uv run python scripts/test_database.py up       # a Postgres with test data, in Docker
uv run pytest                                   # tests that need a database are skipped without one
```

To run every test, start the servers they need. This is what GitHub does for each pull request
(`.github/workflows/tests.yml`):

```bash
mkdir -p out warehouse pg2lake-data
docker compose -f tests/services/docker-compose.yml up -d --wait
docker compose up -d spark                      # the first start downloads its libraries
set -a; . tests/services/test.env; set +a
uv sync --extra mongodb
PG2LAKE_TEST_NO_SKIPS=1 uv run --no-sync pytest
docker compose -f tests/services/docker-compose.yml down
```

On GitHub, the page of a run shows a summary of each job: failures, the slowest tests and the time per file. Its log shows
every test as it finishes, and the results can be downloaded there as JUnit files for 30 days.

`tests/parts.py` divides the tests over GitHub's jobs. `uv run pytest --part "MySQL, verify"` runs one of them. A new test needs
no entry: it runs with "everything else". Pull requests do fewer rounds of the long random tests (`PG2LAKE_TEST_SHORT=1`), and
every night all of them run. A pull request that only changes documentation skips the jobs with databases. `main` requires one
check, "All tests", which passes only if all others did.

[PROJECT.md](PROJECT.md#14-tests) lists what the skipped tests need. To test replication under load, use the
[sandbox](cdc-sandbox.md).
