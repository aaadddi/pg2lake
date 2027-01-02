# Contributing to pg2lake

Bug reports, ideas and code are all welcome. pg2lake is an alpha, so hearing what went wrong for you, or what stopped you
from using it, is as useful as a pull request.

## Report a bug or suggest an idea

Look through the [open issues](https://github.com/aaadddi/pg2lake/issues) and the
[known problems](docs/PROJECT.md#15-known-issues) first. Then [open an issue](https://github.com/aaadddi/pg2lake/issues/new/choose):
there is a form for bugs and one for ideas.

**Issues are public.** Remove passwords, server addresses and real data before you post. When a copy differs, `pg2lake verify`
prints example rows from your table.

**Found a security problem?** Don't open an issue. [Report it privately](https://github.com/aaadddi/pg2lake/security/advisories/new)
instead: only you and the maintainers can see it.

## Change the code

For anything bigger than a small fix, open an issue first, so we can agree on the approach before you spend time on it.

### 1. Set up

You need [uv](https://docs.astral.sh/uv/), and [Docker](https://docs.docker.com/get-started/get-docker/) for a test database.
pg2lake is tested on Linux and macOS, not on Windows. [Fork the repository](https://github.com/aaadddi/pg2lake/fork), then:

```bash
git clone https://github.com/YOUR-NAME/pg2lake.git && cd pg2lake
git switch -c my-change
uv sync
uv run python scripts/test_database.py up       # a Postgres with test data
uv run pg2lake ui                               # try your change in the browser
```

### 2. Find your way around

| You want to change | Look in |
|---|---|
| Reading from Postgres or MySQL | `src/pg2lake/sources/` |
| Writing a file format, Iceberg or Delta | `src/pg2lake/copies/` |
| The row-by-row check | `src/pg2lake/verify/` |
| Replication | `src/pg2lake/cdc/` |
| Table maintenance | `src/pg2lake/maintenance/` |
| Queries, engines and benchmarks | `src/pg2lake/query/` |
| The command line | `src/pg2lake/cli/` |
| The browser interface | `src/pg2lake/ui/` |
| The website | `website/` |

[docs/development.md](docs/development.md) has the full layout, and [docs/PROJECT.md](docs/PROJECT.md) explains how everything
works. New pages in the interface follow [one pattern](docs/architecture.md#interface-pattern).

### 3. Write it

- Keep each pull request to one change.
- One clear job per file, a short comment on every function, and plain, readable code.
- Add a test. For a bug, that's a test that fails without your fix.
- Anything that copies or rewrites data needs a test that every row is still identical.
- Update the page in `docs/` that describes what you changed.
- Never put a login or a server address in the code. They go in `pg2lake.toml`, which Git ignores.

### 4. Test it

```bash
uv run pytest
```

This takes a minute or two and needs no database: tests that need one are skipped. If you changed something that talks to a
database, S3 or Spark, [run the full tests](docs/development.md#run-it-and-test-it) as well. They use throwaway servers in
Docker, never your own database.

### 5. Open a pull request

Say what changes for the user, why, and how you checked it. Add a screenshot if the interface looks different. GitHub then
runs every test with real databases. On your first pull request, that may wait for a maintainer to approve it. All tests must
pass before a merge.

By contributing, you agree that your work is shared under the project's [Apache 2.0 licence](LICENSE).
