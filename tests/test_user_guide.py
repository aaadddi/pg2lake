"""The SQL of docs/database-user.md, run as written: a user with exactly those rights must be enough, and no less.

Needs the disposable servers of the other tests: PG2LAKE_TEST_CDC_PG and PG2LAKE_TEST_MYSQL. Only the names are replaced by
ones that no other test uses. The setting of Postgres's log isn't run, because it needs a restart.
"""

import os
import re
from pathlib import Path

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

import pg2lake

GUIDE = (Path(__file__).parents[1] / "docs" / "database-user.md").read_text()
POSTGRES, MYSQL = os.environ.get("PG2LAKE_TEST_CDC_PG"), os.environ.get("PG2LAKE_TEST_MYSQL")
NAME, PASSWORD = f"guide_{os.getpid()}", "test"


def commands(database: str, heading: str, names: dict[str, str]) -> list[str]:
    """The SQL statements under one heading of the part about one database, with other names."""
    part = re.search(rf"^## {database}\n(.*?)(?=^## |\Z)", GUIDE, re.M | re.S)[1]
    section = re.search(rf"^### {re.escape(heading)}\n(.*?)(?=^### |\Z)", part, re.M | re.S)[1]
    text = "\n".join(re.findall(r"^```sql\n(.*?)^```", section, re.M | re.S))
    for old, new in names.items():
        text = re.sub(rf"\b{old}\b", new, text)
    found = [line.strip() for line in text.split(";") if line.strip()]
    assert found, f"No SQL under {heading}"
    return found


def missing(lake, tables: list[str]) -> set[str]:
    """The names of the requirements that `cdc check` finds unmet."""
    return {c.name for c in lake.cdc().check(tables) if not c.ok}


def copied_once(lake) -> bool:
    """Convert a table and verify it."""
    lake.convert("t", formats="parquet")
    return [r["status"] for r in lake.verify("t", engines="duckdb")] == ["matched"]


@pytest.mark.skipif(not POSTGRES, reason="set PG2LAKE_TEST_CDC_PG to a disposable Postgres with wal_level=logical")
def test_postgres(tmp_path):
    """Copying needs only step 1, replication also step 2, and the user can be removed."""
    user, owner = f"{NAME}_user", f"{NAME}_owner"
    names = {"pg2lake": user, "app_owner": owner, "mydb": NAME}
    server = conninfo_to_dict(POSTGRES)
    with psycopg.connect(POSTGRES, autocommit=True) as admin:
        admin.execute(f"CREATE DATABASE {NAME}")
        admin.execute(f"CREATE ROLE {owner}")
        try:
            with psycopg.connect(**server | {"dbname": NAME}, autocommit=True) as db:
                db.execute(f"GRANT CREATE ON SCHEMA public TO {owner}")
                db.execute(f"SET ROLE {owner}")
                db.execute("CREATE TABLE t (id int PRIMARY KEY, v text)")
                db.execute("CREATE TABLE keyless (v text)")
                db.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
                db.execute("INSERT INTO keyless VALUES ('a'), ('a')")
                db.execute("RESET ROLE")

                for statement in commands("Postgres", "1. Create the user", names):
                    if "orders" not in statement:
                        db.execute(statement)
                db.execute(f"ALTER ROLE {user} PASSWORD '{PASSWORD}'")           # \password in the guide
                url = f"postgresql://{user}@{server['host']}:{server.get('port', 5432)}/{NAME}"
                with pg2lake.connect(url, password=PASSWORD, home=tmp_path) as lake:
                    assert copied_once(lake)
                    assert missing(lake, ["t"]) == {"replication role", "create publication", "table t"}

                    for statement in commands("Postgres", "2. Allow replication", names):
                        if not statement.startswith("ALTER SYSTEM"):
                            db.execute(statement)
                    assert missing(lake, ["t", "keyless"]) == set()
                    cdc = lake.cdc()
                    cdc.init(["t", "keyless"])
                    try:
                        db.execute("UPDATE t SET v = 'new' WHERE id = 1")
                        db.execute("DELETE FROM keyless WHERE ctid = (SELECT min(ctid) FROM keyless)")
                        cdc.run_once()
                        for table in ("t", "keyless"):
                            found = lake.verify(table, targets=["iceberg"])
                            assert [r["status"] for r in found] == ["matched"], found
                    finally:
                        cdc.drop()

                for statement in commands("Postgres", "Remove the user", names):
                    db.execute(statement)
                assert db.execute("SELECT count(*) FROM t").fetchone() == (2,)       # the tables stay
                assert not db.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (user,)).fetchone()
        finally:
            admin.execute(f"DROP DATABASE IF EXISTS {NAME} WITH (FORCE)")
            for role in (user, owner):
                admin.execute(f"DROP ROLE IF EXISTS {role}")


@pytest.mark.skipif(not MYSQL, reason="set PG2LAKE_TEST_MYSQL to a disposable MySQL")
def test_mysql(tmp_path):
    """The same for MySQL. The user can't change a row, as the guide says."""
    pymysql = pytest.importorskip("pymysql")
    from pg2lake.sources.mysql import source
    from test_mysql_first_copy import copied

    server = source._parse(MYSQL)
    where = {"host": server["host"], "port": int(server.get("port", 3306))}
    names = {"pg2lake": NAME, "shop": NAME}
    admin = pymysql.connect(**where, user=server["user"], password=server["password"], autocommit=True)
    with admin, admin.cursor() as db:
        db.execute("SELECT @@GLOBAL.binlog_row_metadata")
        before = db.fetchone()[0]
        db.execute(f"CREATE DATABASE {NAME}")
        try:
            db.execute(f"CREATE TABLE {NAME}.t (id int PRIMARY KEY, v varchar(20))")
            db.execute(f"INSERT INTO {NAME}.t VALUES (1, 'a'), (2, 'b')")
            create, *rights = commands("MySQL", "1. Create the user", names)
            db.execute(create)
            password = db.fetchone()[2]                   # user, host, generated password, ...
            for statement in rights:
                db.execute(statement)

            with pg2lake.connect(f"mysql://{NAME}@{where['host']}:{where['port']}/{NAME}", password=password, kind="mysql",
                                 home=tmp_path) as lake:
                assert copied_once(lake)
                assert {"REPLICATION SLAVE", "REPLICATION CLIENT", "LOCK TABLES"} <= missing(lake, ["t"])

                for statement in commands("MySQL", "2. Allow replication", names):
                    db.execute(statement)
                assert missing(lake, ["t"]) == set()
                cdc = lake.cdc()
                cdc.init(["t"])
                try:
                    db.execute(f"UPDATE {NAME}.t SET v = 'new' WHERE id = 1")
                    db.execute(f"DELETE FROM {NAME}.t WHERE id = 2")
                    cdc.run_once()
                    assert copied(lake.settings, "t") == [(1, "new")]        # verify can't check these tables yet
                finally:
                    cdc.drop()

            with pymysql.connect(**where, user=NAME, password=password, database=NAME) as own, own.cursor() as cursor:
                with pytest.raises(pymysql.err.OperationalError, match="denied"):
                    cursor.execute("DELETE FROM t")
            for statement in commands("MySQL", "Remove the user", names):
                db.execute(statement)
        finally:
            db.execute(f"DROP DATABASE IF EXISTS {NAME}")
            db.execute(f"DROP USER IF EXISTS '{NAME}'@'%'")
            db.execute("RESET PERSIST IF EXISTS binlog_row_metadata")
            db.execute(f"SET GLOBAL binlog_row_metadata = '{before}'")
