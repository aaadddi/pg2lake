# Design: testing pg2lake in the cloud with 100 GB

**Status: design, 2026-12-29. Only the loader (item 3 under "To build") is built.** Tracked in [issue 77](https://github.com/aaadddi/pg2lake/issues/77).

## What it should prove

1. pg2lake copies about 100 GB from a Postgres on Google Cloud to Iceberg tables in S3, and every row is the same.
2. Later changes in Postgres arrive in S3, and every row is the same again, also after interruptions.
3. Someone else's Spark can open the tables by name and gets the same query results as Postgres.

Spark does the checking because pg2lake writes with DuckDB. A mistake in DuckDB could stay hidden if DuckDB also checked.

## Decided on 2026-12-29

| Question | Decision |
|---|---|
| Source and destination | Cloud SQL for Postgres on Google Cloud, S3 on Amazon |
| Who copies | pg2lake's own replication, not a separate script or Spark |
| How Spark finds the tables | AWS Glue. pg2lake keeps the entries up to date |
| Where Spark runs | One EC2 machine, with the same Spark in Docker as now |
| How rows are compared | A checksum computed on each side. No rows are sent |
| Most it may cost | $100 over both clouds |

## The parts

```
Google Cloud, us-east4 (Virginia)             Amazon, us-east-1 (Virginia)

  Cloud SQL (Postgres, TPC-H)                   S3 bucket: Iceberg files
        |  private address                         ^            |
        v                                          |            v
  VM: pg2lake, load, changes, checksums  ----------+     EC2: Spark in Docker
        |                                                       ^
        +-------- current version of each table ---> Glue ------+
```

- **The VM is next to Postgres**, so the uncompressed rows stay in Google's network and only compressed files cross to Amazon.
- **Postgres has no public address.** Only the VM reaches it. The EC2 machine never needs its login.
- **Each side writes its checksums to a `results/` folder in the bucket.** A small script compares the two files.

| Part | First choice of size | Why |
|---|---|---|
| Cloud SQL | 8 vCPU, 32 GB memory, 250 GB SSD | Room for 100 GB, and for the log Postgres keeps during the first copy |
| VM | 8 vCPU, 32 GB memory, 100 GB disk | The first copy is written to disk completely before the upload |
| EC2 | 8 vCPU, 64 GB memory | Joins over 390 million rows. A guess, to be checked at 10 GB |

## Sizes

Measured with TPC-H scale 1 on a laptop, and multiplied by 65. The multiplied numbers are for planning, not measured.

| | Scale 1, measured | Scale 65 |
|---|---|---|
| Postgres, with indexes | 1.5 GB | 100 GB |
| Rows in `lineitem` | 6 million | 390 million |
| Iceberg files | 231 MB | 15 GB |
| Written after changing 0.1% of the orders in `lineitem`, spread out | 167 MB | 11 GB |

The last row matters most. pg2lake rewrites every file that holds a changed row, so few changes spread over a table rewrite nearly all of it
([issue 38](https://github.com/aaadddi/pg2lake/issues/38)). The test should show this honestly, but only a few times, because every run is paid for.

## How rows are compared

For each table, both sides run the same calculation:

1. Every row becomes one text, with its columns in a fixed order. Each value is written as its length in bytes, a colon and the value; NULL as `-`. So two different
   rows never give the same text, not even if a character moves from one column to the next.
2. The first 60 bits of the text's MD5 (15 hexadecimal digits) become a whole number.
3. The rows are put into 1,000 groups by their key. For each group: the number of rows, and the sum of the numbers. Postgres adds them up as `numeric`, Spark as
   `decimal(20,0)`, whose sum has 30 digits. A group at scale 65 has about 390,000 rows, and its sum about 24 digits.

If a group differs, both sides list that group's keys with their checksums, which leads to the exact rows.

**Tried on 2026-12-29** with Postgres 17, and Spark 4.1.4 reading the Parquet files pg2lake wrote: 6 million rows of `lineitem`, all 16 columns. All 1,000 groups were
the same. After one space was added to one comment in Postgres, only that row's group differed. It took 3 s in Postgres and 13 s in Spark, including its start. That trial
joined the values with a simpler separator. The exact rule above was tried afterwards on the same table, with only 10 groups of 600,000 rows each, and gave the same sums too.

The text of a value has to be the same in both. That was shown for whole numbers, decimals, dates and text, which is all TPC-H has. Times, floats, JSON and arrays need
rules of their own, and are not part of this test.

**When it is compared:** the changes are stopped, `cdc run --once` catches up, and then both sides compute. While changes go on, the two sides are at different
moments, so that part uses `pg2lake verify`, which holds both at one moment but reads with DuckDB.

## Glue

pg2lake's own catalog stays the truth. After each commit to a table, pg2lake writes the place of the new metadata file into the table's Glue entry.

- **A crash between the two** leaves Glue one version behind, never wrong. Each run compares the entry with the local catalog and corrects it.
- **Old files are only deleted once Glue has moved on**, so Glue never points to files that are gone.
- **Glue is for reading.** Iceberg's documentation warns that writing to one table through two catalogs can damage it. If the entry is not what pg2lake wrote last, pg2lake
  stops updating it and says so, instead of overwriting someone's change.
- **Long queries:** replaced files are deleted after `--retention`, one hour by default. The test uses a longer time.
- It needs `boto3`, as an optional package (`pg2lake[glue]`).

Glue is a feature for users and not only for this test, so it gets its own design questions, issue and pull request.

## The test, step by step

| | Step | Passes if |
|---|---|---|
| 1 | Load TPC-H in parts, then create the keys | The row counts equal the generated data |
| 2 | `cdc init` with all eight tables | It ends, and Glue lists eight tables |
| 3 | Compare all tables | All checksums are the same |
| 4 | The TPC-H queries on Postgres and in Spark | The results are the same. Both times are recorded |
| 5 | Changes, one kind at a time, with a comparison after each | All checksums are the same, and the changed rows are found by key |
| 6 | Writes for 30 minutes with replication running | `verify` matches meanwhile, and the checksums afterwards |
| 7 | Interruptions, with a comparison after each | All checksums are the same |
| 8 | Delete everything | Both clouds list nothing with the test's label |

**Changes in step 5:** new orders with their items; updates to the newest orders; updates spread over all orders; deletes; a changed key; a row changed and changed back; one
transaction with 1 million rows; `TRUNCATE` of a small table.

**Interruptions in step 7:** pg2lake killed while it uploads; the VM restarted; S3 refused for 10 minutes by taking away the login's permission; Glue refused in the same way.

**Recorded:** time of the first copy, time from a change until it is in S3, highest memory and disk use of the VM, bytes sent, log held by Postgres, query times, and
the bill. There are no targets for these yet.

A failed comparison stops the test, and nothing is deleted until the differing rows are saved.

## Order

| Stage | Where | Continue if |
|---|---|---|
| A. 1 GB | This computer: Postgres, an S3 server and Spark in Docker, without Glue | Steps 1 to 7 pass, with the differences below |
| B. 1 GB | The clouds, with Glue | All steps pass, and deleting leaves nothing |
| C. 10 GB | The clouds | Memory, disk and cost multiplied by 10 fit the machines and the budget |
| D. 100 GB | The clouds | |

**Stage A has no Glue, no VM and no cloud logins**, so three things differ. Stage B tests them as described above.

- **Step 2:** pg2lake's own catalog has to list the eight tables, and Spark opens each by the path of its metadata file.
- **Step 7, the VM restarted:** pg2lake is killed and the Postgres container restarted, both while changes are waiting. Then `cdc run` is started again.
- **Step 7, S3 and Glue refused:** the local S3 server is stopped for 10 minutes. The interruption of Glue is left out.

## Cost

| | Price | At 100 GB |
|---|---|---|
| Cloud SQL as above | about $0.61 an hour | $5 for 8 hours |
| First copy, Google to Amazon | $0.12 per GB | $2 |
| One run after spread-out updates | $0.12 per GB | $1.30 |
| The VM, EC2, S3 and Glue | to be looked up before stage B | |

From Google's price pages on 2026-12-29. They didn't say clearly which region the Cloud SQL prices are for.

- Spread-out updates every 5 minutes would cost about $15 an hour in traffic. Step 6 therefore writes mostly to new orders, and step 5 has the spread-out updates once.
- Budget alerts at $25, $50 and $75 in total. **They arrive late and stop nothing.** So the machines also switch themselves off after 12 hours.
- Cloud SQL keeps costing money until it is deleted, even with everything else off.

## Logins

- **The user creates the accounts, the budget alerts and the logins.** No login goes into the repository, a chat or an issue.
- The EC2 machine gets a role that may only read the bucket's tables and Glue, and write to `results/`.
- The VM gets an Amazon key that may only use this bucket and this Glue database. It is deleted at the end.
- In Postgres, one user with `REPLICATION`. Cloud SQL needs the flag `cloudsql.logical_decoding` and a restart.

## To build

| | What | Kind |
|---|---|---|
| 1 | Spark reads replicated tables in S3 (part of [issue 61](https://github.com/aaadddi/pg2lake/issues/61)) | pg2lake |
| 2 | The checksum comparison, the changes and the queries as scripts | test |
| 3 | `scripts/load_tpch.py` loads in parts. **Done on 2026-12-29**: scale 5 into Postgres took 103 s on a laptop, with 1.9 GB of memory | test |
| 4 | Stage A | test |
| 5 | Glue | pg2lake |
| 6 | Create and delete the cloud resources, all with one label | test |
| 7 | Stages B, C and D | test |

1 to 4 cost nothing and need no account.

## Not known yet

- Whether Spark opens a table in S3 directly by the path of its metadata file. It does so with local files, but Iceberg's documentation doesn't describe it. Item 1 finds out.
  If it doesn't work, Glue has to come before stage A.
- How memory grows for the first copy and for large transactions. Stage C shows it.
- Whether the `cloudsqlsuperuser` role is enough for everything `cdc init` does. Stage B shows it.

## To decide when it is built

- What replication does while Glue can't be reached. Suggested: go on updating S3, warn, and correct Glue later.
- How the cloud resources are created. Suggested: Terraform, because it remembers what it created and deletes exactly that.
