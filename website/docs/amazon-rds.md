title: Amazon RDS and Aurora
summary: Copy or replicate tables from Amazon RDS for PostgreSQL or Aurora PostgreSQL, step by step.

## What you need

| | Copy tables once | Keep copies up to date |
|---|---|---|
| A connection from the computer pg2lake runs on | Yes | Yes |
| A user that can read the tables | Yes | Yes |
| `rds.logical_replication` turned on, and a reboot | | Yes |
| The right to replicate (`rds_replication`) | | Yes |

To copy tables once, skip step 2.

### Which databases work

| Database | Copy once | Replicate |
|---|---|---|
| RDS for PostgreSQL | Yes | Yes |
| Aurora PostgreSQL, full configuration | Should work, not tested yet | Should work, not tested yet |
| Aurora PostgreSQL, **express configuration** | Yes, with a [login token](#login-tokens-iam) | No |

Aurora's express configuration uses [Aurora's default parameter group](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/CHAP_GettingStartedAurora.AuroraPostgreSQL.ExpressConfig.html), where replication is off, and accepts only tokens that expire after 15 minutes. To replicate, choose **Full configuration** when you create a database.

## 1. Allow the connection

**Aurora with express configuration:** skip this step. By default, it isn't in a VPC and has no security group. It is reached through an internet access gateway, and [IAM decides who gets in](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/CHAP_GettingStartedAurora.AuroraPostgreSQL.ExpressConfig.html). You need a [login token](#login-tokens-iam).

If pg2lake runs inside the same VPC as the database, such as on EC2, you only need the inbound rule. Use that computer's security group as the source.

From your own computer, outside AWS:

1. In the RDS console, open the database and choose **Modify**. Under **Connectivity**, open **Additional configuration**, choose **Publicly accessible**, and apply it immediately.
2. On the database's page, open its security group. Under **Inbound rules**, choose **Edit inbound rules**, then **Add rule**: type **PostgreSQL**, source **My IP**. Add a new rule instead of changing an existing one.

> **Never use `0.0.0.0/0` as the source of an inbound rule.** It lets everyone on the internet try to log in. If your own address changes later, choose **My IP** again.

## 2. Turn on replication

Amazon doesn't allow `ALTER SYSTEM`. The setting is in a parameter group, and [a default group can't be changed](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/parameter-groups-overview.html), so you need one of your own.

1. Look up the database's engine version on its **Configuration** tab.
2. Under **Parameter groups**, create a group for that version:

    | | RDS for PostgreSQL 18 | Aurora PostgreSQL 17 |
    |---|---|---|
    | Engine type | PostgreSQL | Aurora PostgreSQL |
    | Family | `postgres18` | `aurora-postgresql17` |
    | Type | DB parameter group | **DB cluster** parameter group |

3. Open the group, choose **Edit**, set `rds.logical_replication` to `1`, and save.
4. Open the database, choose **Modify**, select the group under **Additional configuration**, and apply it immediately.
5. When the status is **Available** again, choose **Actions**, then **Reboot**. For Aurora, reboot the writer instance. The database is unavailable for a short time.

The setting has no effect before the reboot. To check it, run `SHOW wal_level;`, which must say `logical`.

## 3. Choose a user

**To try it out**, use the master user you chose when creating the database, usually `postgres`. It has all the rights if it also created the tables.

**For a database that matters**, create a user that can only read. Connect as the master user, and use your own schema and password:

```sql
CREATE ROLE pg2lake LOGIN PASSWORD 'choose-a-long-password';
GRANT USAGE ON SCHEMA public TO pg2lake;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO pg2lake;
```

This is enough to copy tables. Run the last line again after adding tables. With Aurora's express configuration, this user also needs [the right to sign in with a token](#a-token-for-another-user).

To replicate with this user, give it the right to read the log. Then publish the tables yourself, as their owner:

```sql
GRANT rds_replication TO pg2lake;
CREATE PUBLICATION pg2lake FOR TABLE public.customers, public.orders;
```

Tables without a primary key need one more setting first. [`cdc check`](#from-the-command-line) shows the SQL for them. The web UI can't choose a publication yet, so set up replication with this user from the command line.

## 4. Connect

Copy the **endpoint** from the database's **Connectivity & security** tab. In the web UI, choose **New connection**, then **Postgres**:

| Field | Value |
|---|---|
| URL | `postgresql://postgres@ENDPOINT:5432/postgres?sslmode=require` |
| Password | The database password |
| Schema | `public`, or the schema of your tables |

The last `postgres` in the URL is the name of the database. Change it if yours has another name.

**Test connection** shows what works and what is missing, without saving or changing anything. When **Replication** is green, choose **Connect**, open the connection, and set it up on the **Replication** page. An orange **Replication** line doesn't stop you from copying tables once.

### From the command line

```bash
export PG2LAKE_PG_DSN="postgresql://pg2lake@ENDPOINT:5432/postgres?sslmode=require"
read -rs PGPASSWORD && export PGPASSWORD      # type the password and press Enter

pg2lake tables
pg2lake convert customers orders
pg2lake verify customers orders
```

To replicate with the publication from step 3:

```bash
pg2lake cdc check customers orders --publication pg2lake
pg2lake cdc init customers orders --publication pg2lake
pg2lake cdc run
```

With the master user, leave out `--publication`. pg2lake then makes the publication itself. To write to a bucket, add `--folder s3://my-bucket/lake` to `init`. See [change data capture](keep-up-to-date.html) for everything else.

### Check Amazon's certificate

`sslmode=require` encrypts the connection, but doesn't check that the server is Amazon's. To check that too, for RDS and for Aurora with full configuration, download [Amazon's certificates](https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem) and end the URL with:

```text
?sslmode=verify-full&sslrootcert=/path/to/global-bundle.pem
```

The gateway of Aurora's express configuration uses other certificates, [AWS's general root certificates](https://docs.aws.amazon.com/acm/latest/userguide/acm-concepts.html), so this file may not work there. We haven't tried it.

## Login tokens (IAM)

If the database uses IAM authentication, enter a token as the password. Get one with **Get token** on the database's page, or with the AWS command line:

```bash
aws rds generate-db-auth-token --hostname ENDPOINT --port 5432 --username postgres --region REGION
```

A token is valid for [15 minutes](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/UsingWithRDS.IAMDBAuth.html). pg2lake can't renew it, so tokens work for copying tables, but not for replication that keeps running. Use a password for that.

### A token for another user

The user from step 3 needs two things before it can sign in with a token:

1. The role `rds_iam`. Afterwards it [can't sign in with its password any more](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/UsingWithRDS.IAMDBAuth.html), so only do this if you want tokens:

    ```sql
    GRANT rds_iam TO pg2lake;
    ```

2. An [IAM policy](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/UsingWithRDS.IAMDBAuth.IAMPolicy.html) for whoever creates the token. It allows `rds-db:connect` on this user. `RESOURCE-ID` is the database's resource ID on the **Configuration** tab, not its name:

    ```json
    {
      "Version": "2012-10-17",
      "Statement": [{
        "Effect": "Allow",
        "Action": "rds-db:connect",
        "Resource": "arn:aws:rds-db:REGION:ACCOUNT-ID:dbuser:RESOURCE-ID/pg2lake"
      }]
    }
    ```

Then create the token with `--username pg2lake`, and use `pg2lake` in the URL.

## Problems and solutions

| You see | What to do |
|---|---|
| **No answer within 5 s** | The inbound rule is missing, your address has changed, or the database isn't publicly accessible. See [step 1](#1-allow-the-connection) |
| **Password authentication failed** | Check the password. You can set a new master password under **Modify** |
| **PAM authentication failed** | This user signs in with a token, and the token is wrong or has expired. Get a new one |
| **`wal_level`: replica; needs logical** | `rds.logical_replication` isn't active. On the **Configuration** tab, the parameter group must be yours and say **In sync**. If it says **Pending reboot**, reboot |
| **Your parameter group isn't in the list** | It was made for another version or engine. Create one whose family matches the database |
| **There are no tables in `public`** | The database is empty, or your tables are in another schema. The message names the schemas that have some |
| **Log since last run** shows 64 MB, but nothing changed | Normal. RDS changes to a new 64 MB log file from time to time, and the whole last file is counted. It only matters if the number keeps growing |

## When you stop

**Remove a replication you no longer run.** Until then, RDS keeps its log for pg2lake, [which can fill the database's storage](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/PostgreSQL.Concepts.General.FeatureSupport.LogicalReplication.html). Use **Stop replicating** on the Replication page, or `pg2lake cdc drop`. If you made the publication yourself, also run `DROP PUBLICATION pg2lake;`.

After a test, also delete the database in the RDS console and remove the inbound rule.

## What we tested

On 31 December 2026, from a laptop outside AWS, with the master user:

- **RDS for PostgreSQL 18**, `db.t4g.micro`: the first copy of two tables to S3, then an insert, an update and a delete, which all arrived.
- **Aurora PostgreSQL 17**, express configuration: copying two tables with a login token.

Not tested on Amazon yet: a separate user with a publication or a token, Aurora with full configuration, checking Amazon's certificate, and what happens to a replication after a failover or a major version upgrade.
