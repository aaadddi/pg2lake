"""What `cdc check` finds on a MySQL server before replication (sources/mysql/replication.py).

The tests with a server need a disposable MySQL (not MariaDB) whose user may change settings, else they are skipped:

    PG2LAKE_TEST_MYSQL="host=127.0.0.1 port=53306 user=root password=test"
"""

import os
from contextlib import contextmanager

import pytest

pymysql = pytest.importorskip("pymysql")

from test_mysql_first_copy import own_statistics  # noqa: E402

from pg2lake.connection.config import make_settings  # noqa: E402
from pg2lake.sources.mysql import replication, source  # noqa: E402

URL = os.environ.get("PG2LAKE_TEST_MYSQL")
needs_mysql = pytest.mark.skipif(not URL, reason="set PG2LAKE_TEST_MYSQL to a disposable MySQL")
DB = "pg2lake_setup"
GOOD = {"version": "8.4.13", "version_comment": "MySQL Community Server - GPL", "basedir": "/usr/", "log_bin": "ON",
        "binlog_expire_logs_seconds": "2592000"}


class FakeConnection:
    """Answers queries from a list of (start of the query, rows or error)."""

    def __init__(self, *answers):
        """Remember the answers."""
        self.answers = answers

    @contextmanager
    def cursor(self):
        """The connection is its own cursor."""
        yield self

    def execute(self, sql, args=None):
        """Find the answer to a query."""
        self.rows = next((rows for start, rows in self.answers if sql.startswith(start)), [])
        if isinstance(self.rows, Exception):
            raise self.rows

    def fetchall(self):
        """The rows of the last query."""
        return self.rows


# ---------------------------------------------------------------- without a server


@pytest.mark.parametrize("version, comment, ok", [
    ("8.0.36", "MySQL", True), ("9.6.0", "MySQL", True), ("5.7.44", "MySQL", False), ("11.8.10-MariaDB-ubu2404", "", False)])
def test_version(version, comment, ok):
    """Older versions and MariaDB are refused, with a link to the report."""
    found = replication._check_version({"version": version, "version_comment": comment})
    assert found.ok is ok and (replication.REPORT in found.detail) is not ok


@pytest.mark.parametrize("version, setting, logs", [
    ("8.0.36", None, False), ("8.4.13", None, False), ("9.5.0", "OFF", False), ("9.6.0", "OFF", True), ("9.6.0", "ON", False),
    ("9.7.1", "OFF", True), ("10.0.0", "OFF", True), ("9.6.0", None, False)])
def test_which_servers_log_cascades(version, setting, logs):
    """The version alone isn't enough: 9.6 can be set to the old behaviour."""
    show = {"version": version} | ({"innodb_native_foreign_keys": setting} if setting else {})
    assert replication._logs_cascades(show) is logs


@pytest.mark.parametrize("seconds, days, purge, ok, warns", [
    ("86399", "0", "ON", False, False), ("86400", "0", "ON", True, True), ("604799", "0", "ON", True, True),
    ("604800", "0", "ON", True, False), ("0", "0", "ON", True, False), ("60", "0", "OFF", True, False),
    ("0", "3", "ON", True, True)])
def test_retention(seconds, days, purge, ok, warns):
    """Under a day is refused, under a week gives a warning, both with the command."""
    show = {"binlog_expire_logs_seconds": seconds, "expire_logs_days": days, "binlog_expire_logs_auto_purge": purge}
    found = replication._check_retention(FakeConnection(), show, on_rds=False)
    assert (found.ok, bool(found.warning)) == (ok, warns)
    if not ok or warns:
        assert "SET PERSIST binlog_expire_logs_seconds = 604800;" in found.detail + found.warning


@pytest.mark.parametrize("aurora, hours, ok, warns", [
    (False, None, False, False), (False, "12", False, False), (False, "24", True, True), (False, "168", True, False),
    (True, None, True, True), (True, "12", False, False), (True, "168", True, False)])
def test_retention_on_rds(aurora, hours, ok, warns):
    """Amazon RDS has a setting of its own, and MySQL's says nothing there. Aurora keeps 24 hours when it
    isn't set. The answers are taken from the documentation."""
    conn = FakeConnection(("CALL mysql.rds_show", [("binlog retention hours", hours, "...")]))
    found = replication._check_retention(conn, GOOD | ({"aurora_version": "3.08.0"} if aurora else {}), on_rds=True)
    assert (found.ok, bool(found.warning)) == (ok, warns)
    if not ok:
        assert "mysql.rds_set_configuration('binlog retention hours', 168)" in found.detail and "SET PERSIST" not in found.detail


def test_retention_on_rds_that_cannot_be_read():
    """Not knowing is no reason to go on."""
    conn = FakeConnection(("CALL", pymysql.err.OperationalError(1370, "execute command denied")))
    found = replication._check_retention(conn, GOOD, on_rds=True)
    assert not found.ok and "execute command denied" in found.detail


@pytest.mark.parametrize("grants, exact, given", [
    (["GRANT ALL PRIVILEGES ON *.* TO `u`@`%`"], False, True),
    (["GRANT SELECT, LOCK TABLES ON `shop`.* TO `u`@`%`"], False, True),
    (["GRANT SELECT, LOCK TABLES ON `other`.* TO `u`@`%`"], False, False),
    (["GRANT LOCK TABLES ON `sh%`.* TO `u`@`%`"], False, True),
    (["GRANT LOCK TABLES ON `sh%`.* TO `u`@`%`"], True, False),
    ([r"GRANT LOCK TABLES ON `sh\_p`.* TO `u`@`%`"], False, False),
    (["GRANT SELECT ON `shop`.* TO `u`@`%`"], False, False),
    (["GRANT SELECT ON `shop`.`LOCK TABLES` TO `u`@`%`"], False, False),
    (["GRANT LOCK TABLES ON *.* TO `u`@`%`", "REVOKE LOCK TABLES ON `shop`.* FROM `u`@`%`"], True, False),
    (["GRANT LOCK TABLES ON *.* TO `u`@`%`", "REVOKE LOCK TABLES ON `other`.* FROM `u`@`%`"], True, True),
])
def test_reading_grants(grants, exact, given):
    """Rights on one database, on a pattern of names, and rights taken away again."""
    assert replication._granted(grants, "LOCK TABLES", "shop", exact) is given


def test_a_right_on_one_database_is_not_a_right_on_the_server():
    """Following the log needs a right on everything."""
    assert not replication._granted(["GRANT ALL PRIVILEGES ON `shop`.* TO `u`@`%`"], "REPLICATION SLAVE", None, False)


# ---------------------------------------------------------------- with a server


@pytest.fixture
def server():
    """A cursor of the administrator, an empty database, and the server's settings put back afterwards."""
    login = source._parse(URL)
    conn = pymysql.connect(host=login["host"], port=int(login["port"]), user=login["user"], password=login["password"],
                           autocommit=True)
    names = [*replication._LOG_SETTINGS, "binlog_expire_logs_seconds"]
    with conn.cursor() as cursor:
        before = {name: cursor.execute(f"SELECT @@GLOBAL.{name}") and cursor.fetchone()[0] for name in names}
        cursor.execute(f"DROP DATABASE IF EXISTS {DB}")
        cursor.execute(f"CREATE DATABASE {DB}")
        cursor.execute(f"USE {DB}")
        cursor.execute("SET GLOBAL binlog_row_metadata = 'FULL'")
        yield cursor
        for name, value in before.items():
            cursor.execute(f"SET GLOBAL {name} = %s", [value])
        cursor.execute(f"DROP DATABASE {DB}")
        cursor.execute(f"DROP USER IF EXISTS {DB}")
        cursor.execute(f"DROP ROLE IF EXISTS {DB}_role")
    conn.close()


def settings_for(user=None, options=""):
    """The settings of a connection to the test database."""
    login = source._parse(URL)
    return make_settings(f"mysql://{user or login['user']}@{login['host']}:{login['port']}/{DB}{options}",
                         password=login["password"], kind="mysql")


def run_check(*tables, user=None):
    """The checks by name, as the administrator or as another user."""
    with replication.connect(settings_for(user)) as conn:
        return {c.name: c for c in replication.check(conn, DB, list(tables))}


@needs_mysql
def test_a_ready_server(server):
    """With the right settings there is nothing to say about the server."""
    with own_statistics(server):                     # other tests turn logging off
        found = run_check()
    assert [c for c in found.values() if not c.ok or c.warning] == [] and "log retention" in found


@needs_mysql
@pytest.mark.parametrize("name, wrong", [
    ("binlog_format", "MIXED"), ("binlog_row_image", "MINIMAL"), ("binlog_row_metadata", "MINIMAL"),
    ("binlog_row_value_options", "PARTIAL_JSON"), ("binlog_transaction_compression", 1)])
def test_a_wrong_setting_and_its_command(server, name, wrong):
    """A wrong setting is found, and running the command that is shown repairs it."""
    server.execute(f"SET GLOBAL {name} = %s", [wrong])
    found = run_check()
    assert [n for n, c in found.items() if not c.ok] == [name]
    command = found[name].detail.split("Run ")[1].rstrip(";")
    server.execute(command)
    server.execute(f"RESET PERSIST {name}")
    assert run_check()[name].ok


@needs_mysql
def test_a_short_retention(server):
    """The real setting is read."""
    server.execute("SET GLOBAL binlog_expire_logs_seconds = 3600")
    found = run_check()["log retention"]
    assert not found.ok and "1 hour;" in found.detail and "the log takes" in found.detail


@needs_mysql
def test_rights_and_their_commands(server):
    """Missing rights are named, and running the commands that are shown is enough, also through a role."""
    password = source._parse(URL)["password"]
    server.execute(f"CREATE USER {DB} IDENTIFIED BY %s", [password])
    server.execute(f"GRANT SELECT ON {DB}.* TO {DB}")
    server.execute("CREATE TABLE t (id INT PRIMARY KEY)")
    rights = ["REPLICATION SLAVE", "REPLICATION CLIENT", "LOCK TABLES"]
    found = run_check("t", user=DB)
    assert [n for n, c in found.items() if not c.ok] == rights
    server.execute(f"CREATE ROLE {DB}_role")
    for right in rights:
        command = found[right].detail.split("can run ")[1].rstrip(";")
        server.execute(command.replace(f"'{DB}'@'%'", f"{DB}_role"))
    server.execute(f"GRANT {DB}_role TO {DB}")
    assert not run_check("t", user=DB)["LOCK TABLES"].ok                      # given, but not turned on
    server.execute(f"SET DEFAULT ROLE {DB}_role TO {DB}")
    assert all(c.ok for c in run_check("t", user=DB).values())
    server.execute(f"REVOKE {DB}_role FROM {DB}")
    for right in rights:
        server.execute(found[right].detail.split("can run ")[1].rstrip(";"))
    assert all(c.ok for c in run_check("t", user=DB).values())


@needs_mysql
def test_first_sign_in_without_encryption(server):
    """MySQL then wants the password encrypted with its own key, which PyMySQL does with the package `cryptography`."""
    server.execute(f"CREATE USER {DB} IDENTIFIED BY %s", [source._parse(URL)["password"]])
    server.execute(f"GRANT SELECT ON {DB}.* TO {DB}")
    with replication.connect(settings_for(DB, "?ssl_mode=disabled")) as conn:
        assert replication._rows(conn, "SHOW STATUS LIKE 'Ssl_cipher'") == [("Ssl_cipher", "")]


@needs_mysql
def test_tables(server):
    """Which tables can be replicated, how their rows are recognised, and why others are refused."""
    for sql in ("CREATE TABLE two (v INT, b INT, a INT, PRIMARY KEY (a, b))", "CREATE TABLE no_key (v INT, UNIQUE (v))",
                "CREATE TABLE inexact (f DOUBLE PRIMARY KEY)", "CREATE TABLE file_row (file_row_number INT)",
                "CREATE TABLE isam (id INT PRIMARY KEY) ENGINE=MyISAM", "CREATE TABLE shape (id INT PRIMARY KEY, g GEOMETRY)",
                "CREATE VIEW seen AS SELECT * FROM two", "CREATE TABLE `we``ird %s` (`a``b` INT PRIMARY KEY)"):
        server.execute(sql)
    found = run_check("two", "no_key", "inexact", "file_row", "isam", "shape", "seen", "we`ird %s", "nothing")
    detail = {name.removeprefix("table "): (c.ok, c.detail) for name, c in found.items() if name.startswith("table ")}
    assert detail["two"] == (True, "key: b, a")
    assert detail["no_key"][0] and detail["inexact"][0]
    assert "complete rows" in detail["no_key"][1] and "complete rows" in detail["inexact"][1]
    assert detail["we`ird %s"] == (True, "key: a`b")
    for name, part in (("file_row", "file_row_number"), ("isam", "MyISAM"), ("shape", "column g"),
                       ("seen", "not an ordinary table"), ("nothing", "not found")):
        assert not detail[name][0] and part in detail[name][1], name


@needs_mysql
def test_a_changed_column_is_noticed(server):
    """The number that stands for a column's type changes with the type, and only then."""
    server.execute("CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(10))")
    with replication.connect(settings_for()) as conn:
        first = replication.describe_table(conn, DB, "t").columns
        assert replication.describe_table(conn, DB, "t").columns == first
        server.execute("ALTER TABLE t MODIFY v VARCHAR(20)")
        second = replication.describe_table(conn, DB, "t").columns
    assert first[0] == second[0] and first[1] != second[1]


@needs_mysql
def test_warning_about_cascades(server):
    """Every kind of rule that changes child rows is found, and only where the server doesn't log them."""
    rules = {"on_delete": "ON DELETE CASCADE", "on_update": "ON UPDATE CASCADE", "set_null": "ON DELETE SET NULL",
             "plain": "", "restricted": "ON DELETE RESTRICT ON UPDATE NO ACTION"}
    server.execute("CREATE TABLE `par``ent` (id INT PRIMARY KEY)")
    for name, rule in rules.items():
        server.execute(f"CREATE TABLE {name} (id INT PRIMARY KEY, p INT, FOREIGN KEY (p) REFERENCES `par``ent` (id) {rule})")
    found = run_check(*rules)
    assert all(found[f"table {name}"].ok for name in rules)
    warned = {name for name in rules if found[f"table {name}"].warning}
    server.execute("SELECT VERSION()")
    logs = tuple(int(n) for n in server.fetchone()[0].split("-")[0].split(".")) >= (9, 6)
    assert warned == (set() if logs else {"on_delete", "on_update", "set_null"})
    if warned:
        text = found["table on_delete"].warning
        assert "a change in par`ent" in text and replication.REPORT in text
