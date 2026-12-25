title: The interface
summary: What each page does. Everything runs on your computer and opens in your browser.

```bash
pg2lake ui
```

The interface is called **Dr. Lake**. Every page works the same way: the key numbers are at the top, lists are tables, and a button on each row opens the details.

![The Overview page: three tables in Postgres, all copied, with a list of tables and buttons for what to do next.](../assets/screens/overview.webp)

## Connect a database

The first page lists your connections. Click **New connection**, choose Postgres or MySQL, and fill in the address and password.

The list is saved, but **passwords are not**. After you reload the page, pg2lake asks again.

## The pages

| Page | What you can do there |
|---|---|
| Overview | See your tables, their copies, and what to do next |
| Tables | Look inside a copy, find its folder, download it, or update it |
| Replication | Keep copies up to date automatically |
| Snapshots | See your data as it was at an earlier moment, or take a snapshot now |
| Changes | See what was added, changed and removed, with the old and new values |
| Convert | Make copies, in any format and folder, and check them |
| Storage | Compare the size and number of files of each copy with Postgres |
| Doctor | See the health of each Iceberg table, and fix it |
| Query | Run a question on Postgres and every copy, and compare |
| Benchmark | Run all example questions, or open an earlier result |

For MySQL, the pages that only work with Postgres say so.

## Keep it private

The interface has no login. Anyone who can open it can read your data. Use it on your own computer, and **don't make it reachable from the internet or an office network**.
