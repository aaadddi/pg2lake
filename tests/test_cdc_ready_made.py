"""Replication with a publication that an administrator made, by a user with nothing but SELECT and REPLICATION.

Needs the Postgres of test_cdc_postgres.py. Each test has a user of its own, who owns nothing.
"""

import subprocess
import sys
from dataclasses import replace

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

import pg2lake
from pg2lake.cdc import CDC, CDCError, change_log, state
from pg2lake.cdc.main import NeedsNewCopy
from pg2lake.connection.config import make_settings
from pg2lake.sources.postgres import checks, replication

from test_cdc_postgres import FILL, SIMPLE, URL, src  # noqa: F401

pytestmark = pytest.mark.skipif(not URL, reason="set PG2LAKE_TEST_CDC_PG to a disposable Postgres with wal_level=logical")
KEYLESS = "CREATE TABLE k (a int, v text)"
FILL_KEYLESS = "INSERT INTO k SELECT i % 50, 'x' FROM generate_series(1, 200) i"


class Limited:
    """`src`, used by a user with few rights, with a project of its own in `home`. `src.sql` stays the administrator."""

    def __init__(self, src, home):  # noqa: F811
        """Makes the user, without any rights."""
        self.src, self.user, self.name = src, f"{src.schema}_user", f"{src.schema}_pub"
        src.sql(f"DROP ROLE IF EXISTS {self.user}", f"CREATE ROLE {self.user} LOGIN PASSWORD 'few-rights'")
        self.dsn = make_conninfo(URL, user=self.user, password="few-rights")
        self.lake = pg2lake.connect(self.dsn, schema=src.schema, home=home)
        self.cdc = self.lake.cdc()

    def grant(self, *tables):
        """Exactly the rights of the guide."""
        self.src.sql(f"ALTER ROLE {self.user} REPLICATION", f"GRANT USAGE ON SCHEMA {self.src.schema} TO {self.user}",
                     f"GRANT SELECT ON {', '.join(tables)} TO {self.user}")

    def publish(self, what):
        """The administrator's publication."""
        self.src.sql(f"CREATE PUBLICATION {self.name} FOR {what}")

    def init(self, *tables, **options):
        """Set up replication with that publication."""
        return self.cdc.init(list(tables), publication=self.name, **options)

    def same(self, *tables):
        """The copies are identical to the tables."""
        res = self.lake.verify(list(tables), engines="duckdb")
        assert res and all(r["ok"] for r in res), res

    def check(self, *tables, publication=None):
        """{name: Check}"""
        return {c.name: c for c in self.cdc.check(list(tables), self.name if publication is None else publication)}

    def close(self):
        """Remove this user's replication, its publications, and the user. The tables are removed with `src`."""
        if state.load(self.lake.settings.warehouse):
            self.cdc.drop(force=True)
        self.lake.close()
        for name, in self.src.con.execute("SELECT pubname FROM pg_publication WHERE pubname LIKE %s", (f"{self.src.schema}%",)).fetchall():
            self.src.con.execute(sql.SQL("DROP PUBLICATION {}").format(sql.Identifier(name)))
        self.src.sql(f"DROP OWNED BY {self.user}", f"DROP ROLE {self.user}")


@pytest.fixture
def few(src, tmp_path):  # noqa: F811
    """A Limited in the folder `limited`."""
    limited = Limited(src, tmp_path / "limited")
    try:
        yield limited
    finally:
        limited.close()


@pytest.fixture
def ready(few):
    """A keyed and a keyless table, published the right way."""
    few.src.sql(SIMPLE, FILL, KEYLESS, FILL_KEYLESS, "ALTER TABLE k REPLICA IDENTITY FULL")
    few.grant("t", "k")
    few.publish("TABLE t, k")
    return few


# ---------------------------------------------------------------- working with few rights

def test_everything_works_with_select_and_replication(ready):
    src = ready.src  # noqa: F811
    assert all(c.ok for c in ready.check("t", "k").values())
    assert ready.init("t", "k") == {"t": 5000, "k": 200}
    src.sql("INSERT INTO t VALUES (6000, 'new', 1)", "UPDATE t SET v = 'changed' WHERE id < 10", "DELETE FROM t WHERE id = 20",
            "UPDATE k SET v = 'y' WHERE a = 1", "DELETE FROM k WHERE a = 2")
    assert len(ready.cdc.pending()) == 1 + 9 + 1 + 4 + 4
    ready.cdc.run_once()
    ready.same("t", "k")
    src.sql("TRUNCATE t, k")
    ready.cdc.snapshot("empty")
    ready.same("t", "k")
    assert ready.cdc.status()["ready_made"]
    with psycopg.connect(ready.dsn) as conn, pytest.raises(psycopg.errors.InsufficientPrivilege):
        conn.execute(f"DELETE FROM {src.schema}.t")


def test_drop_removes_only_the_slot(ready):
    ready.init("t", "k")
    left = ready.cdc.undo_sql()
    ready.cdc.drop()
    src = ready.src  # noqa: F811
    assert src.slots() == 0 and src.identity("k") == "f"
    assert src.con.execute("SELECT count(*) FROM pg_publication WHERE pubname = %s", (ready.name,)).fetchone()[0] == 1
    src.sql("UPDATE k SET v = 'z'", *left, "UPDATE k SET v = 'zz'")
    assert src.identity("k") == "d" and src.identity("t") == "d"


def test_a_setup_that_fails_leaves_the_publication(ready, monkeypatch):
    from pg2lake.cdc import iceberg

    with monkeypatch.context() as m:
        m.setattr(iceberg, "write_snapshots", lambda *_: (_ for _ in ()).throw(RuntimeError("disk full")))
        with pytest.raises(RuntimeError, match="disk full"):
            ready.init("t", "k")
    assert ready.src.slots() == 0 and state.load(ready.lake.settings.warehouse) is None
    ready.init("t", "k")
    ready.same("t", "k")


def test_a_setting_is_never_changed_even_by_an_owner(src, few):  # noqa: F811
    """`src` is a superuser: it could, but the publication is the administrator's."""
    src.sql(KEYLESS, FILL_KEYLESS)
    few.publish("TABLE k")
    with pytest.raises(CDCError, match="REPLICA IDENTITY FULL"):
        src.cdc.init(["k"], publication=few.name)
    assert src.identity("k") == "d"


def test_another_replication_of_its_own_keeps_the_setting(src, ready):  # noqa: F811
    """One that pg2lake published itself is removed: the administrator's publication still needs FULL."""
    src.sql("CREATE TABLE k2 (a int)", "INSERT INTO k2 VALUES (1)")
    src.cdc.init(["k2"])
    assert src.identity("k2") == "f"
    src.sql(f"ALTER PUBLICATION {ready.name} ADD TABLE k2")
    src.cdc.drop()
    src.sql("UPDATE k2 SET a = 2")
    assert src.identity("k2") == "f"


# ---------------------------------------------------------------- other tables in the publication

@pytest.mark.parametrize("what", ["ALL TABLES", "TABLES IN SCHEMA {schema}", "TABLE t, other"])
def test_other_tables_are_ignored(few, what):
    src = few.src  # noqa: F811
    src.sql(SIMPLE, FILL, "CREATE TABLE other (id int PRIMARY KEY)")
    few.grant("t")
    few.publish(what.format(schema=src.schema))
    few.init("t")
    src.sql("INSERT INTO other VALUES (1)", "BEGIN", "INSERT INTO other VALUES (2)", "UPDATE t SET v = 'x' WHERE id = 1", "COMMIT",
            "TRUNCATE other", "INSERT INTO other VALUES (3)")
    done = few.cdc.run_once()["tables"]
    assert list(done) == ["t"] and done["t"]["changes"] == 1
    few.same("t")
    src.sql("CREATE TABLE later (id int PRIMARY KEY)", "INSERT INTO later VALUES (1)", "TRUNCATE t, other")
    written = src.con.execute("SELECT pg_current_wal_flush_lsn()").fetchone()[0]
    few.cdc.run_once()
    few.same("t")
    kept = src.con.execute("SELECT confirmed_flush_lsn >= %s::pg_lsn FROM pg_replication_slots WHERE slot_name = %s",
                           (written, few.cdc.status()["slot"])).fetchone()
    assert kept == (True,)                                                  # the log of other tables isn't kept
    if what.startswith("TABLE "):
        src.sql(f"ALTER PUBLICATION {few.name} ADD TABLE later", "DELETE FROM later", "INSERT INTO t VALUES (1, 'back', 0)")
        few.cdc.run_once()                                                  # a table more is no reason to stop
        few.same("t")


@pytest.mark.parametrize("statements, message", [
    (["ALTER TABLE t RENAME TO old"], "No longer published: t"),
    (["ALTER TABLE t RENAME TO old", "CREATE TABLE t (LIKE old INCLUDING ALL)"], "another one with its name"),
    (["ALTER TABLE t RENAME TO old", "UPDATE old SET v = 'x' WHERE id = 1", "ALTER TABLE old RENAME TO t"], "renamed"),
    (["ALTER TABLE t RENAME TO old", "CREATE TABLE t (LIKE old INCLUDING ALL)", "INSERT INTO t VALUES (1, 'x', 1)", "DROP TABLE t",
      "ALTER TABLE old RENAME TO t"], "replaced for a while"),
])
def test_a_renamed_or_replaced_table_is_noticed(few, statements, message):
    few.src.sql(SIMPLE, FILL)
    few.grant("t")
    few.publish("ALL TABLES")
    few.init("t")
    few.src.sql(*statements)
    with pytest.raises(NeedsNewCopy, match=message):
        few.cdc.run_once()


def test_naming_the_tables_is_safer(few):
    """Why the check warns about publications that don't: these two leave no trace in Postgres's catalog."""
    src = few.src  # noqa: F811
    src.sql(SIMPLE, FILL)
    few.grant("t")
    few.publish("ALL TABLES")
    assert "UNLOGGED" in few.check("t")["publication"].warning
    src.sql(f"DROP PUBLICATION {few.name}")
    few.publish("TABLE t")
    assert not few.check("t")["publication"].warning
    few.init("t")
    with pytest.raises(psycopg.errors.ObjectNotInPrerequisiteState):
        src.sql("ALTER TABLE t SET UNLOGGED")
    away = f"{src.schema}_away"
    src.sql(f"CREATE SCHEMA {away}", f"ALTER TABLE t SET SCHEMA {away}", f"UPDATE {away}.t SET v = 'x' WHERE id = 1",
            f"ALTER TABLE {away}.t SET SCHEMA {src.schema}", f"DROP SCHEMA {away}")
    with pytest.raises(NeedsNewCopy, match="renamed"):
        few.cdc.run_once()


def test_two_tables_that_swap_names_for_a_while(few):
    """Their ids and names are the same as before afterwards, but the rows of one were logged under the name of the other."""
    src = few.src  # noqa: F811
    src.sql(SIMPLE, FILL, "CREATE TABLE u (LIKE t INCLUDING ALL)")
    few.grant("t", "u")
    few.publish("TABLE t, u")
    few.init("t", "u")
    swap = ["ALTER TABLE t RENAME TO between", "ALTER TABLE u RENAME TO t", "ALTER TABLE between RENAME TO u"]
    src.sql(*swap, "INSERT INTO u VALUES (9999, 'of t', 1)", *swap)
    with pytest.raises(NeedsNewCopy, match="t was renamed to"):
        few.cdc.run_once()


def test_a_partition_has_to_be_named(few):
    """Through its partitioned table only, nothing would show that it was taken out for a while."""
    src = few.src  # noqa: F811
    src.sql("CREATE TABLE whole (id int PRIMARY KEY, v text) PARTITION BY RANGE (id)",
            "CREATE TABLE part PARTITION OF whole FOR VALUES FROM (0) TO (100)", "INSERT INTO whole VALUES (1, 'a')")
    few.grant("part")
    few.publish("TABLE whole")
    assert "only as part of a partitioned table" in few.check("part")["publication"].detail
    statements, name = few.cdc.setup_sql(["part"], few.name)
    assert name == few.name and len(statements) == 1
    src.sql(*statements)
    few.init("part")
    src.sql("INSERT INTO whole VALUES (2, 'b')")
    few.cdc.run_once()
    few.same("part")


@pytest.mark.parametrize("what", ["whole", "part"])
def test_a_publication_that_sends_partitions_as_their_table(few, what):
    """Adding the partition wouldn't help, and naming it isn't enough: if its table is added for a while, changes are sent as that
    table's. So another publication is suggested, and this one stays as it is."""
    src = few.src  # noqa: F811
    src.sql("CREATE TABLE whole (id int PRIMARY KEY) PARTITION BY RANGE (id)", "CREATE TABLE part PARTITION OF whole FOR VALUES FROM (0) TO (100)")
    few.grant("part")
    few.publish(f"TABLE {what} WITH (publish_via_partition_root = true)")
    assert "publish_via_partition_root" in few.check("part")["publication"].detail
    statements, name = few.cdc.setup_sql(["part"], few.name)
    assert name != few.name and [s.split(" FOR ")[0] for s in statements] == [f'CREATE PUBLICATION "{name}"']
    few.name = f"{src.schema}_second"
    src.sql(*(s.replace(f'PUBLICATION "{name}"', f'PUBLICATION "{few.name}"') for s in statements))
    assert few.check("part")["publication"].ok


@pytest.mark.parametrize("name", ["Upper", 'comma, "quote" and space'])
def test_any_name_of_a_publication(few, name):
    few.src.sql(SIMPLE, FILL)
    few.grant("t")
    few.name = f"{few.src.schema}_{name}"
    few.src.con.execute(sql.SQL("CREATE PUBLICATION {} FOR TABLE t").format(sql.Identifier(few.name)))
    few.init("t")
    few.src.sql("UPDATE t SET v = 'x' WHERE id = 1")
    few.cdc.run_once()
    few.same("t")


# ---------------------------------------------------------------- a publication that changes

LOSE = "UPDATE t SET v = 'lost' WHERE id = 1"


@pytest.mark.parametrize("statements, message", [
    (["ALTER PUBLICATION {p} DROP TABLE t", LOSE, "ALTER PUBLICATION {p} ADD TABLE t"], "t was taken out of the publication"),
    (["ALTER PUBLICATION {p} DROP TABLE t"], "No longer published: t"),
    (["ALTER PUBLICATION {p} SET (publish = 'insert')", LOSE, "ALTER PUBLICATION {p} SET (publish = 'insert, update, delete, truncate')"],
     "was changed or made anew"),
    (["DROP PUBLICATION {p}", LOSE, "CREATE PUBLICATION {p} FOR TABLE t, k"], "was changed or made anew"),
    (["DROP PUBLICATION {p}"], "is gone"),
    (["ALTER PUBLICATION {p} SET TABLE t WHERE (id < 100), k"], "t was taken out of the publication"),
])
def test_a_change_that_may_lose_rows_stops_it(ready, statements, message):
    ready.init("t", "k")
    before = ready.cdc.status()["position"]
    ready.src.sql(*(s.format(p=ready.name) for s in statements))
    for _ in range(2):                                 # and it stays stopped
        with pytest.raises(NeedsNewCopy, match=message):
            ready.cdc.run_once()
    assert ready.cdc.status()["position"] == before
    assert [r["status"] for r in ready.lake.verify("t", engines="duckdb")] == ["failed"]


def test_a_change_during_a_round_is_noticed_before_it_is_applied(ready, monkeypatch):
    ready.init("t", "k")
    ready.src.sql("UPDATE t SET v = 'x' WHERE id = 2")
    real = replication.read_round

    def meanwhile(*args):
        """A round, and a change to the publication right after it."""
        yield from real(*args)
        ready.src.sql(f"ALTER PUBLICATION {ready.name} DROP TABLE t", LOSE, f"ALTER PUBLICATION {ready.name} ADD TABLE t")

    with monkeypatch.context() as m:
        m.setattr(replication, "read_round", meanwhile)
        with pytest.raises(NeedsNewCopy, match="taken out"):
            ready.cdc.run_once()
    assert change_log.read(ready.lake.settings, "t") == []


def test_a_change_between_the_checks_and_the_plan(ready, monkeypatch):
    """What setup saves to compare with later has to be complete itself."""
    source = ready.cdc.source
    real = source.check

    def then_narrowed(*args):
        """The checks pass, and then the publication sends less."""
        found = real(*args)
        ready.src.sql(f"ALTER PUBLICATION {ready.name} SET (publish = 'insert')")
        return found

    with monkeypatch.context() as m:
        m.setattr(source, "check", then_narrowed)
        with pytest.raises(ValueError, match="doesn't send updates"):
            ready.init("t", "k")
    assert ready.src.slots() == 0 and state.load(ready.lake.settings.warehouse) is None


def test_copying_again_goes_on_with_the_same_publication(ready):
    ready.init("t", "k")
    ready.src.sql(f"ALTER PUBLICATION {ready.name} DROP TABLE t", LOSE, f"ALTER PUBLICATION {ready.name} ADD TABLE t")
    with pytest.raises(NeedsNewCopy):
        ready.cdc.run_once()
    ready.cdc.start_over()
    assert state.load(ready.lake.settings.warehouse).publication == ready.name
    ready.src.sql("UPDATE t SET v = 'seen' WHERE id = 2")
    ready.cdc.run_once()
    ready.same("t", "k")


# ---------------------------------------------------------------- the checks

@pytest.mark.parametrize("what, message", [
    ("TABLE k", "doesn't have t"),
    ("TABLE t WHERE (id < 100), k", "leaves out rows or columns of t"),
    ("TABLE t (id, v), k", "leaves out rows or columns of t"),
    ("TABLE t, k WITH (publish = 'insert, update')", "doesn't send deletes, truncates"),
    ("TABLE t, k WITH (publish_via_partition_root = true)", "has publish_via_partition_root"),
])
def test_an_unfit_publication_is_refused(few, what, message):
    few.src.sql(SIMPLE, FILL, KEYLESS, "ALTER TABLE k REPLICA IDENTITY FULL")
    few.grant("t", "k")
    few.publish(what)
    found = few.check("t", "k")["publication"]
    assert not found.ok and message in found.detail
    with pytest.raises(CDCError, match=message.split(" ")[0]):
        few.init("t", "k")
    assert few.src.slots() == 0


def test_a_publication_of_pg2lake_itself_is_refused(src, few):  # noqa: F811
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    own = src.cdc.status()["publication"]
    assert checks.OUR_NAMES.fullmatch(own)
    few.grant("t")
    assert "belongs to a replication" in few.check("t", publication=own)["publication"].detail
    statements, name = few.cdc.setup_sql(["t"], own)
    assert name != own and statements[-1].startswith("CREATE PUBLICATION")


def test_a_missing_publication_names_those_that_fit(ready):
    found = ready.check("t", "k", publication="nope")["publication"]
    assert not found.ok and "no publication nope" in found.detail and ready.name in found.detail


def test_missing_rights_are_named(few):
    few.src.sql(SIMPLE, KEYLESS)
    found = few.check("t", "k", publication="")
    assert {n for n, c in found.items() if not c.ok} == {"read tables", "replication role", "create publication", "table t", "table k"}
    assert found["read tables"].detail == f"no USAGE on the schema {few.src.schema}; no SELECT on t, k"
    assert "may not read it" in found["table t"].detail and "doesn't own the table" in found["table t"].detail
    assert [c.group for c in few.cdc.check(["t"])][:4] == ["Network", "Login", "Server", "Tables"]


def test_an_owner_without_the_schema(few):
    """Each table says it, because the page offers the tables whose own check is met."""
    few.src.sql(SIMPLE, f"ALTER TABLE t OWNER TO {few.user}")
    found = few.check("t", publication="")
    assert "no USAGE on the schema" in found["table t"].detail and not found["table t"].ok


def test_no_free_slot(src, monkeypatch):  # noqa: F811
    """Both the check and the SQL say what helps."""
    src.sql(SIMPLE)
    real = checks._look
    monkeypatch.setattr(checks, "_look", lambda *args: replace(real(*args), slots=2, slots_used=2))
    found = {c.name: c for c in src.cdc.check(["t"])}["replication slots"]
    assert not found.ok and "max_replication_slots" in found.detail
    assert [s.split(";")[0] for s in src.cdc.setup_sql(["t"])[0]] == ["ALTER SYSTEM SET max_replication_slots = 7"]


def test_row_level_security_says_what_helps(ready):
    ready.src.sql("ALTER TABLE t ENABLE ROW LEVEL SECURITY")
    assert "BYPASSRLS" in ready.check("t")["table t"].detail
    ready.src.sql(f"ALTER ROLE {ready.user} BYPASSRLS")
    assert ready.check("t")["table t"].ok


# ---------------------------------------------------------------- the SQL for the administrator

@pytest.mark.parametrize("named", [True, False])
def test_the_sql_is_all_that_is_needed(few, named):
    """Run as it is printed, with odd names, it makes every check pass, and the application can go on writing."""
    src = few.src  # noqa: F811
    src.sql(SIMPLE, FILL, 'CREATE TABLE "Odd ""name" (a int)', 'INSERT INTO "Odd ""name" VALUES (1)')
    tables, wanted = ["t", 'Odd "name'], few.name if named else ""
    statements, name = few.cdc.setup_sql(tables, wanted)
    assert name == wanted or not named
    if not named:                                      # on a server that others use, a name of our own
        statements = [s.replace(f'PUBLICATION "{name}"', f'PUBLICATION "{few.name}"') for s in statements]
    full = next(i for i, s in enumerate(statements) if "REPLICA IDENTITY FULL" in s)
    assert statements.index("BEGIN;") < full < next(i for i, s in enumerate(statements) if "CREATE PUBLICATION" in s) < len(statements) - 1
    src.con.execute("\n".join(statements))
    src.sql('UPDATE "Odd ""name" SET a = 2')
    found = few.cdc.check(tables, few.name)
    assert all(c.ok for c in found), found
    assert few.cdc.setup_sql(tables, few.name) == ([], few.name)
    assert few.cdc.setup_sql(tables)[0] == []                                # it finds the one that is there


def test_the_sql_publishes_nothing_if_a_table_is_busy(few):
    """Without FULL, publishing would make the application's updates fail."""
    src = few.src  # noqa: F811
    src.sql(KEYLESS, FILL_KEYLESS)
    statements = [s.replace(f"'{replication.LOCK_WAIT_S}s'", "'200ms'") for s in few.cdc.setup_sql(["k"], few.name)[0]]
    with psycopg.connect(URL) as other, psycopg.connect(URL, autocommit=True) as admin:
        other.execute(f"SELECT count(*) FROM {src.schema}.k")
        for statement in statements:                   # as psql does: it goes on after an error
            try:
                admin.execute(statement)
            except psycopg.Error:
                pass
    src.sql("UPDATE k SET v = 'still works'")
    assert src.con.execute("SELECT count(*) FROM pg_publication WHERE pubname = %s", (few.name,)).fetchone()[0] == 0


def test_an_unfit_publication_is_left_as_it_is(few):
    few.src.sql(SIMPLE, FILL, "CREATE TABLE u (id int PRIMARY KEY)")
    few.grant("t", "u")
    few.publish("TABLE t")
    assert few.cdc.setup_sql(["t", "u"], few.name) == ([f'ALTER PUBLICATION "{few.name}" ADD TABLE "{few.src.schema}"."u";'], few.name)
    few.src.sql(f"ALTER PUBLICATION {few.name} SET (publish = 'insert')")
    statements, name = few.cdc.setup_sql(["t", "u"], few.name)
    assert name != few.name and len(statements) == 1 and statements[0].startswith("CREATE PUBLICATION")


def test_an_owner_needs_no_sql(src):  # noqa: F811
    src.sql(SIMPLE, KEYLESS)
    assert src.cdc.setup_sql(["t", "k"]) == ([], "")
    assert all(c.ok for c in src.cdc.check(["t", "k"]))


# ---------------------------------------------------------------- no connection

def test_how_far_connecting_got(src, few):  # noqa: F811
    def found(**change):
        """The checks with something in the address changed."""
        cdc = CDC(make_settings(make_conninfo(few.dsn, **change), None, src.schema, few.lake.settings.warehouse.parent))
        return cdc.check(["t"])

    wrong = found(password="wrong-secret")
    assert [(c.name, c.ok) for c in wrong[:2]] == [("network", True), ("login", False)]
    assert "password" in wrong[1].detail and "wrong-secret" not in wrong[1].detail
    assert all(c.skipped and c.detail == "not checked" for c in wrong[2:]) and len(wrong) == 5
    closed = found(port=1)
    assert not closed[0].ok and "nothing listens" in closed[0].detail and all(c.skipped for c in closed[1:])
    assert "no computer with this name" in found(host="nowhere.invalid")[0].detail


@pytest.mark.parametrize("error, answered", [
    ('connection to server on socket "/tmp/.s.PGSQL.5432" failed: FATAL:  Peer authentication failed for user "me"', True),
    ('connection to server on socket "/tmp/.s.PGSQL.5432" failed: No such file or directory', False)])
def test_a_socket_of_this_computer(tmp_path, error, answered):
    """There is nothing to try there, but only a server can refuse a login."""
    found = checks.connection_failed(make_settings("host=/tmp dbname=x", None, "public", tmp_path), psycopg.OperationalError(error))
    assert found[0].ok == answered and (found[1].skipped, found[1].ok) == (not answered, False) and len(found) == 5


# ---------------------------------------------------------------- the commands

def test_the_commands(few, tmp_path, request):
    """Checking, running the SQL as it was printed, setting up and removing."""
    src = few.src  # noqa: F811
    src.sql(SIMPLE, FILL, KEYLESS, FILL_KEYLESS)

    def run(*args, dsn=few.dsn):
        """`pg2lake cdc ...` in a process of its own, with its project in `commands`."""
        return subprocess.run([sys.executable, "-c", "from pg2lake.cli.main import main; main()", "cdc", *args, "--url", dsn,
                               "--schema", src.schema, "--home", str(tmp_path / "commands")], capture_output=True, text=True, timeout=60)

    settings = make_settings(few.dsn, None, src.schema, tmp_path / "commands")
    request.addfinalizer(lambda: CDC(settings).drop(force=True) if state.load(settings.warehouse) else None)
    missing = run("check", "t", "k", "--publication", few.name)
    assert missing.returncode == 1 and "An administrator can run this" in missing.stdout, missing
    assert f"(with the same connection options as now): pg2lake cdc check t k --publication={few.name}" in missing.stdout and "few-rights" not in missing.stdout
    refused = run("init", "t", "k", "--publication", few.name)
    assert refused.returncode and "pg2lake cdc check" in refused.stdout + refused.stderr
    block = missing.stdout.split("same database:\n\n")[1].split("\n\nThen check again")[0]
    src.con.execute(block)
    assert run("check", "t", "k", "--publication", few.name).returncode == 0
    made = run("init", "t", "k", "--publication", few.name)
    assert made.returncode == 0 and f"for the publication {few.name}" in made.stdout, made
    dropped = run("drop")
    assert dropped.returncode == 0 and "The publication stays" in dropped.stdout and f'DROP PUBLICATION "{few.name}"' in dropped.stdout
    assert src.slots() == 0
    unreachable = run("check", dsn=make_conninfo(few.dsn, port=1))
    assert unreachable.returncode == 1 and "✗ network" in unreachable.stdout and "– login: not checked" in unreachable.stdout, unreachable


def test_other_sources_have_none(tmp_path):
    cdc = CDC(make_settings("mysql://u@127.0.0.1:1/shop", None, "shop", tmp_path, "mysql"))
    for action in (cdc.check, cdc.init):
        with pytest.raises(CDCError, match="MySQL has no publications"):
            action(["t"], publication="p")
