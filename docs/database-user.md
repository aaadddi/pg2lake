# Create a database user for pg2lake

pg2lake uses the login you give it and can only do what that user may do. On a test database, the administrator's login is fine. On a
database that matters, give pg2lake a user of its own: you can see what it does, limit it, and remove it without touching anything else.

- [Postgres](#postgres)
- [MySQL](#mysql)

Run the SQL as an administrator, and replace the names with your own. `tests/test_user_guide.py` runs these commands as written, on
Postgres 17 and MySQL 8.4.

**Not covered yet:** managed services, such as Amazon RDS, Google Cloud SQL and Azure. They have other ways to change settings and to
give the right to replicate, which we haven't tried ([#101](https://github.com/aaadddi/pg2lake/issues/101)).

## What do you need?

| You want to | Postgres | MySQL |
|---|---|---|
| Copy tables once (`convert`, `sync`) and `verify` them | [Read the tables](#1-create-the-user) | [Read the tables](#1-create-the-user-1) |
| Keep copies up to date (`cdc`) | [Replication](#2-allow-replication) too | [Replication](#2-allow-replication-1) too |

## Postgres

In the examples, the database is `mydb`, the tables are in the schema `public`, and `app_owner` is the role that owns them.

### 1. Create the user

Connect to `mydb`, for example with `psql mydb`:

```sql
CREATE ROLE pg2lake LOGIN;
GRANT USAGE ON SCHEMA public TO pg2lake;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO pg2lake;
```

Set a password in `psql`, which asks for it, so it isn't kept in your history:

```
\password pg2lake
```

This is all you need to copy tables once. `ALL TABLES` means the tables that exist now: run the last line again after adding some.
To allow only a few, name them: `GRANT SELECT ON orders, customers TO pg2lake;`.

### 2. Allow replication

**The server's log.** `SHOW wal_level;` must say `logical`. If it doesn't, run this and restart Postgres:

```sql
ALTER SYSTEM SET wal_level = 'logical';
```

**The user's rights:**

```sql
ALTER ROLE pg2lake REPLICATION;
GRANT CREATE ON DATABASE mydb TO pg2lake;
GRANT app_owner TO pg2lake;
```

| Right | What for |
|---|---|
| `REPLICATION` | To create a replication slot and read the log |
| `CREATE` on the database | To create a publication: the list of tables whose changes Postgres sends |
| Member of the owner's role | Postgres lets only a table's owner publish it, or turn on `REPLICA IDENTITY FULL` |

To see who owns the tables:

```sql
SELECT tablename, tableowner FROM pg_tables WHERE schemaname = 'public';
```

If they have several owners, grant each of those roles.

> [!WARNING]
> **As a member of the owner's role, this user can also change and delete the tables.** pg2lake never changes your rows, but anyone who
> has its password can. Keep the password as safe as the application's. If the owner is a superuser, such as `postgres`, don't grant
> that role: it would make pg2lake a superuser in practice. An ordinary role should own the tables first.
>
> We plan to need less: an administrator creates the publication, and pg2lake only gets `SELECT` and `REPLICATION`
> ([#101](https://github.com/aaadddi/pg2lake/issues/101)).

### 3. Check it

```bash
uv run pg2lake cdc check orders customers --url "postgresql://pg2lake@db.example.com:5432/mydb" -W
```

`-W` asks for the password. The check only reads. It shows each requirement, and what to do about those that aren't met.

### What pg2lake changes in Postgres

- **`convert`, `sync`, `tables`:** nothing. They only read.
- **`verify` of a replicated table:** a temporary replication slot, which is gone afterwards.
- **`cdc init`:** one publication and one replication slot. Tables without a usable primary key also get `REPLICA IDENTITY FULL`, so that
  Postgres logs complete old rows ([why](cdc.md#tables-without-a-primary-key)).
- **`cdc drop`:** removes the publication and the slot, and puts that setting back.

**Don't leave a slot unused.** Postgres keeps its log until pg2lake has read it, and that can fill the disk. If you stop replicating,
run `cdc drop`.

### Remove the user

First run `uv run pg2lake cdc drop` for every replication. Then, connected to `mydb`:

```sql
DROP OWNED BY pg2lake;
DROP ROLE pg2lake;
```

`DROP OWNED` takes away the user's rights in this database, and deletes what the user itself owns there. pg2lake creates no tables, so
that is nothing unless you used this login for something else. If it has rights in other databases, run the first line there too.

## MySQL

MySQL 8.0 or later. MariaDB tables can be copied once, but not replicated yet. In the examples, the database is `shop`.

### 1. Create the user

```sql
CREATE USER 'pg2lake'@'%' IDENTIFIED BY RANDOM PASSWORD;
GRANT SELECT ON shop.* TO 'pg2lake'@'%';
```

MySQL makes a password and shows it once: save it in your password manager. `'%'` allows connections from any address. If pg2lake always
runs on the same computer, use its address instead, such as `'pg2lake'@'10.0.0.5'`, here and in all commands below.

This is all you need to copy tables once.

### 2. Allow replication

**The server's log.** One setting differs from MySQL's default. This changes it, also for after a restart; the log gets somewhat larger:

```sql
SET PERSIST binlog_row_metadata = 'FULL';
```

The others are right unless someone changed them, and the check in step 3 tells you: the binlog is on, with `binlog_format = ROW`,
`binlog_row_image = FULL`, no `binlog_row_value_options`, and `binlog_transaction_compression = OFF`.

MySQL deletes its log by age, **whether or not pg2lake has read it**: after 30 days by default. pg2lake refuses less than 24 hours, and
warns below 7 days.

**The user's rights:**

```sql
GRANT LOCK TABLES ON shop.* TO 'pg2lake'@'%';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'pg2lake'@'%';
```

| Right | What for |
|---|---|
| `REPLICATION SLAVE` | To read the log. MySQL can only give this for the whole server, so it includes the changes to other databases |
| `REPLICATION CLIENT` | To ask where the log ends |
| `LOCK TABLES` | To stop writes for a moment, so that the first copy and the log start at the same place |

This user can't change your rows.

**Optional.** An administrator can turn logging off for a session (`sql_log_bin = 0`), and its changes then never reach the copy. This lets
pg2lake warn you about it:

```sql
GRANT SELECT ON performance_schema.* TO 'pg2lake'@'%';
```

### 3. Check it

```bash
uv run pg2lake cdc check orders customers --kind mysql --url "mysql://pg2lake@db.example.com:3306/shop" -W
```

For MySQL, replication works from the command line and Python, not yet in the interface: see [what to know about it](cdc.md#mysql).

### What pg2lake changes in MySQL

Nothing. `cdc init` locks the tables against writes for a moment. If a long transaction is using them, it gives up after 5 seconds.

### Remove the user

First run `uv run pg2lake cdc drop` for every replication. Then:

```sql
DROP USER 'pg2lake'@'%';
```

## Save the connection

To avoid typing the address every time, run `uv run pg2lake config --init` and put it in `pg2lake.toml`. Git ignores that file. See
[Configuration](configuration.md#settings-file), also for encrypted connections, which you should use for a database on another computer.
