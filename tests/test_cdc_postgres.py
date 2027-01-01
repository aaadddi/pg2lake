"""CDC against a real Postgres: the copy must be identical after every kind of change.

Needs a disposable Postgres with logical replication; skipped without one:

    docker run -d --rm --name pg2lake-cdc-test -e POSTGRES_PASSWORD=test -p 127.0.0.1:55433:5432 postgres:17 -c wal_level=logical
    PG2LAKE_TEST_CDC_PG=postgresql://postgres:test@127.0.0.1:55433/postgres uv run pytest tests/test_cdc_postgres.py
"""

import os
import random
import threading
import time

import psycopg
import pytest

import pg2lake
from pg2lake import sources
from pg2lake.cdc import CDC, CDCError, iceberg, replications, state
from pg2lake.cdc.main import NeedsNewCopy
from pg2lake.copies import catalog
from pg2lake.sources.postgres import replication as postgres

from s3_server import s3_folder

# With PG2LAKE_TEST_CDC_S3=1, every test here and in the files that import `src` keeps its tables on the S3 server of
# test_s3.py (PG2LAKE_TEST_S3) instead of in the project's folder.
S3 = os.environ.get("PG2LAKE_TEST_CDC_S3")
URL = os.environ.get("PG2LAKE_TEST_CDC_PG")
pytestmark = pytest.mark.skipif(not URL, reason="set PG2LAKE_TEST_CDC_PG to a disposable Postgres with wal_level=logical")


class Source:
    """A fresh schema, its Lake, and helpers to change and check it."""

    def __init__(self, schema, home):
        self.schema, self.con = schema, psycopg.connect(URL, autocommit=True)
        self.con.execute(f"CREATE SCHEMA {schema}")
        self.con.execute(f"SET search_path = {schema}")
        self.lake = pg2lake.connect(URL, schema=schema, home=home)
        self.cdc = self.lake.cdc()

    def sql(self, *statements):
        for s in statements:
            self.con.execute(s)

    def check(self, *tables, engines="duckdb"):
        self.cdc.run_once()
        self.same(*tables, engines=engines)

    def same(self, *tables, engines="duckdb"):
        if S3:
            engines = "duckdb"                        # the others can't read S3
        res = self.lake.verify(list(tables), engines=engines)
        assert res
        assert all(r["ok"] for r in res), "\n".join(str(r) for r in res if not r["ok"])

    def identity(self, table):
        """The table's REPLICA IDENTITY, as Postgres's one-letter code."""
        return self.con.execute("SELECT relreplident::text FROM pg_class WHERE oid = %s::regclass", (table,)).fetchone()[0]

    def slots(self):
        return self.con.execute("SELECT COUNT(*) FROM pg_replication_slots WHERE slot_name LIKE %s",
                                (f"pg2lake_{self.schema}%",)).fetchone()[0]

    def close(self):
        for workspace in replications.active(self.lake.settings).values():
            CDC(workspace).drop()
        self.lake.close()
        self.con.execute(f"DROP SCHEMA {self.schema} CASCADE")
        self.con.close()


@pytest.fixture
def src(tmp_path, request, monkeypatch):
    if S3:
        folder, init = s3_folder(monkeypatch), CDC.init
        monkeypatch.setattr(CDC, "init", lambda self, *a, **k: init(self, *a, **{"every_s": 60, **k, "folder": k.get("folder") or folder}))
    s = Source(f"cdc_{os.getpid()}_{abs(hash(request.node.name)) % 10**6}", tmp_path)
    try:
        yield s
    finally:
        s.close()


SIMPLE = "CREATE TABLE t (id int PRIMARY KEY, v text, n numeric(12, 2))"
FILL = "INSERT INTO t SELECT i, 'row ' || i, i * 1.25 FROM generate_series(1, 5000) i"

TYPES = {
    "i2": ("smallint", ["-32768", "7"]), "i8": ("bigint", ["9223372036854775807", "0"]),
    "n": ("numeric(38,10)", ["1234567890123456789012345678.0123456789", "-0.5"]),
    "nu": ("numeric", ["1234567.123456789012", "0.1"]), "r": ("real", ["0.1", "3.4028235e38"]),
    "d": ("float8", ["0.1", "Infinity"]), "b": ("bool", ["t", "f"]), "tx": ("text", ["é \n\\x '\"", ""]),
    "vc": ("varchar(9)", ["ab ", "NULL"]), "ch": ("char(6)", ["ab", "abcdef"]), "nm": ("name", ["x", "y"]),
    "u": ("uuid", ["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "00000000-0000-0000-0000-000000000000"]),
    "dt": ("date", ["0044-03-15", "9999-12-31"]), "ts": ("timestamp", ["2024-01-01 10:00:00.123456", "1900-01-01"]),
    "tz": ("timestamptz", ["2024-06-01 10:00:00.5+05:30", "1883-01-01 00:00+00"]),
    "di": ("date", ["infinity", "-infinity"]), "db": ("date", ["0044-03-15 BC", "20000-02-03"]),
    "si": ("timestamp", ["infinity", "-infinity"]), "sb": ("timestamp", ["0044-03-15 00:00:00 BC", "20000-02-03 10:00:00.5"]),
    "zi": ("timestamptz", ["infinity", "-infinity"]), "zb": ("timestamptz", ["0044-03-15 10:00:00.5+00 BC", "20000-02-03 00:00+00"]),
    "ti": ("time", ["08:01:02", "08:01:02.5"]), "ttz": ("timetz", ["08:01:02+03", "23:59:59.5-07"]),
    "e": ("mood", ["sad", "ok"]), "j": ("json", ['{"a":  1}', "[1,2]"]), "jb": ("jsonb", ['{"b":1,"a":  1.50}', '"x"']),
    "ba": ("bytea", ["\\x00ff10", "\\x"]), "ia": ("int[]", ["{1,NULL,3}", "{}"]),
    "ta": ("text[]", ['{"a b","q\\"x\\\\y",NULL}', "{é,\"\"}"]), "boa": ("bool[]", ["{t,f}", "{NULL}"]),
    "ip": ("inet", ["10.0.0.1", "::1"]), "cd": ("cidr", ["10.0.0.0/8", "::/0"]),
    "ma": ("macaddr", ["08:00:2b:01:02:03", "08:00:2b:01:02:04"]), "bi": ("bit(3)", ["101", "000"]),
}


def test_every_type_arrives_as_the_snapshot_stores_it(src):
    """The same values once through the snapshot and once through the WAL must be the same rows."""
    names = ", ".join(TYPES)
    literal = lambda typ, v: "NULL" if v == "NULL" else "'" + v.replace("'", "''") + f"'::{typ}"  # noqa: E731
    rows = [", ".join(literal(t, vals[i]) for t, vals in TYPES.values()) for i in (0, 1)]
    src.sql("CREATE TYPE mood AS ENUM ('sad', 'ok')",
            f"CREATE TABLE ty (id int PRIMARY KEY, {', '.join(f'{c} {t}' for c, (t, _) in TYPES.items())})",
            *[f"INSERT INTO ty (id, {names}) VALUES ({i}, {r})" for i, r in enumerate(rows)])
    src.cdc.init(["ty"])
    src.same("ty")
    src.sql(*[f"INSERT INTO ty (id, {names}) VALUES ({i + 10}, {r})" for i, r in enumerate(rows)],
            "INSERT INTO ty (id) VALUES (99)", "UPDATE ty SET id = id + 100 WHERE id < 2")
    src.check("ty")


def test_inserts_updates_deletes_and_nothing(src):
    src.sql(SIMPLE, FILL)
    assert src.cdc.init(["t"]) == {"t": 5000}
    src.sql("INSERT INTO t VALUES (6000, 'new', 1)", "UPDATE t SET v = 'changed' WHERE id % 1000 = 0",
            "DELETE FROM t WHERE id BETWEEN 10 AND 20", "UPDATE t SET id = 7000 WHERE id = 1")
    src.check("t", engines=["duckdb", "clickhouse"])
    before = iceberg.position(src.lake.settings, "t")
    assert src.cdc.run_once()["tables"] == {}
    assert iceberg.position(src.lake.settings, "t") == before      # no commit without changes
    st = src.cdc.status()
    assert st["slot_state"] == "reserved" and st["behind_bytes"] < 1 << 20


def test_truncate_and_empty_table(src):
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    src.sql("INSERT INTO t VALUES (9001, 'lost', 1)", "TRUNCATE t", "INSERT INTO t VALUES (1, 'after', 2)")
    src.check("t")
    src.sql("DELETE FROM t")
    src.check("t")
    src.sql(FILL)
    src.check("t")


def test_unchanged_large_values(src):
    big = "(SELECT string_agg(md5((random() * i)::text), '') FROM generate_series(1, 2000) i)"
    src.sql("CREATE TABLE t (id int PRIMARY KEY, small int, big text)",
            *[f"INSERT INTO t VALUES ({i}, 0, {big})" for i in range(5)])
    src.cdc.init(["t"])
    src.sql("UPDATE t SET small = 1 WHERE id = 0", "UPDATE t SET id = 50, small = 2 WHERE id = 1",
            f"INSERT INTO t VALUES (9, 0, {big})", "UPDATE t SET small = 3 WHERE id = 9")
    src.check("t")
    src.sql("UPDATE t SET small = small + 1")          # every value left out, some in rewritten files
    src.check("t")


def test_composite_and_odd_names(src):
    src.sql('CREATE TABLE "Order Items" ("a b" text, "K" uuid DEFAULT gen_random_uuid(), "v""q" int, '
            'PRIMARY KEY ("K", "a b"))', """INSERT INTO "Order Items" SELECT 'x' || i, DEFAULT, i FROM generate_series(1, 100) i"""
            .replace("SELECT 'x' || i, DEFAULT, i", "SELECT 'x' || i, gen_random_uuid(), i"))
    src.cdc.init(["Order Items"])
    src.sql('''UPDATE "Order Items" SET "v""q" = -1 WHERE "a b" = 'x7' ''', '''DELETE FROM "Order Items" WHERE "a b" = 'x8' ''')
    src.check("Order Items")


def test_random_changes_while_running(src):
    """Snapshot and replication while two sessions write without pause; then the copies must be exact."""
    src.sql(SIMPLE, FILL, "CREATE TABLE u (id bigint PRIMARY KEY, a int, b text)",
            "INSERT INTO u SELECT i, i, 'b' FROM generate_series(1, 200000) i")
    stop, errors = threading.Event(), []

    def writer(seed):
        rnd = random.Random(seed)
        try:
            with psycopg.connect(URL, autocommit=True) as con:
                con.execute(f"SET search_path = {src.schema}")
                while not stop.is_set():
                    with con.transaction():
                        for _ in range(rnd.randint(1, 8)):
                            i, x = rnd.randint(1, 6000), rnd.random()
                            if x < .4:
                                con.execute("INSERT INTO t VALUES (%s, %s, %s) ON CONFLICT (id) DO UPDATE SET "
                                            "v = excluded.v, n = excluded.n", (i, str(x), round(x, 2)))
                            elif x < .6:
                                con.execute("DELETE FROM t WHERE id = %s", (i,))
                            elif x < .7:
                                con.execute("UPDATE t SET id = id + 10000 * %s WHERE id = %s", (seed, i))
                            else:
                                con.execute("UPDATE u SET a = a + 1 WHERE id = %s", (i * 30,))
                        if rnd.random() < .1:
                            raise psycopg.Rollback
        except psycopg.errors.DeadlockDetected:
            pass
        except psycopg.errors.UniqueViolation:
            pass
        except Exception as e:
            errors.append(e)

    def forever(seed):
        while not stop.is_set():
            writer(seed + 0)

    threads = [threading.Thread(target=forever, args=(n,)) for n in (1, 2)]
    [t.start() for t in threads]
    try:
        time.sleep(.3)
        src.cdc.init(["t", "u"])
        changes = sum(d["changes"] for _ in range(8) for d in src.cdc.run_once()["tables"].values())
    finally:
        stop.set()
        [t.join() for t in threads]
    assert not errors and changes > 500
    src.check("t", "u", engines=["duckdb", "clickhouse"])


@pytest.mark.parametrize("where", ["before second table", "before confirm"])
def test_crash_between_commits_applies_nothing_twice(src, monkeypatch, where):
    src.sql(SIMPLE, FILL, "CREATE TABLE u (id int PRIMARY KEY)")
    src.cdc.init(["t", "u"])
    src.sql("UPDATE t SET v = v || '!' WHERE id < 100", "INSERT INTO u VALUES (1)")
    real, calls = iceberg.apply, []

    def apply(*a):
        calls.append(a[1])
        if len(calls) == 2 and where == "before second table":
            raise RuntimeError("crash")
        return real(*a)

    with monkeypatch.context() as m:
        m.setattr(iceberg, "apply", apply)
        if where == "before confirm":
            m.setattr(postgres, "confirm", lambda *_: (_ for _ in ()).throw(RuntimeError("crash")))
        with pytest.raises(RuntimeError, match="crash"):
            src.cdc.run_once()
    src.sql("UPDATE t SET v = v || '?' WHERE id < 50")
    src.check("t", "u")


def test_rounds_split_a_backlog(src, monkeypatch):
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    monkeypatch.setattr(postgres.read_round, "__defaults__", (50,))
    src.sql(*[f"UPDATE t SET n = {i} WHERE id % 97 = {i}" for i in range(12)])
    assert src.cdc.run_once()["transactions"] == 12
    src.same("t")


@pytest.mark.parametrize("ddl, message", [
    ("ALTER TABLE t ADD COLUMN extra int", "added extra"),
    ("ALTER TABLE t DROP COLUMN v", "removed v"),
    ("ALTER TABLE t ALTER COLUMN n TYPE numeric(14, 3)", "type changed: n"),
    ("ALTER TABLE t RENAME TO t2", "No longer published: t"),
    ("DROP TABLE t", "No longer published: t"),
])
def test_schema_change_stops_with_the_reason(src, ddl, message):
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    src.sql(ddl)
    with pytest.raises(CDCError, match=message):
        src.cdc.run_once()


KEYED = "CREATE TABLE t (id int PRIMARY KEY, code int NOT NULL UNIQUE, v text)"
FILL_KEYED = "INSERT INTO t SELECT i, i + 100000, 'x' FROM generate_series(1, 100) i"
MOVE_KEY = "ALTER TABLE t DROP CONSTRAINT t_pkey, ADD PRIMARY KEY (code)"
KEY_BACK = "ALTER TABLE t DROP CONSTRAINT t_pkey, ADD PRIMARY KEY (id)"
OTHER_IDENTITY = "ALTER TABLE t REPLICA IDENTITY USING INDEX t_code_key"


@pytest.mark.parametrize("statements, message", [
    ([MOVE_KEY], "primary key of t changed: it was id and is now code"),
    ([MOVE_KEY, "DELETE FROM t WHERE id = 7"], "primary key of t changed: it was id and is now code"),
    (["ALTER TABLE t REPLICA IDENTITY FULL, DROP CONSTRAINT t_pkey"], "primary key of t changed: it was id and is now none"),
    ([OTHER_IDENTITY, "DELETE FROM t WHERE id = 7"], "identifies the rows of t by code, not by id"),
    # Back to normal by the time it is read, which only the log can tell.
    ([MOVE_KEY, "DELETE FROM t WHERE id = 7", KEY_BACK], "identifies the rows of t by code, not by id"),
    ([OTHER_IDENTITY, "DELETE FROM t WHERE id = 7", "ALTER TABLE t REPLICA IDENTITY DEFAULT"], "identifies the rows of t by code"),
])
def test_a_changed_key_stops_it_before_deletes_are_lost(src, statements, message):
    src.sql(KEYED, FILL_KEYED)
    src.cdc.init(["t"])
    src.sql("DELETE FROM t WHERE id = 1")
    src.check("t")
    before = src.cdc.status()["position"]
    src.sql(*statements)
    for _ in range(2):                                 # and it stays stopped
        with pytest.raises(CDCError, match=message):
            src.cdc.run_once()
    assert src.cdc.status()["position"] == before
    assert [r["status"] for r in src.lake.verify("t", engines="duckdb")] == ["failed"]


@pytest.mark.parametrize("statements", [
    [MOVE_KEY, KEY_BACK], [KEY_BACK], ["ALTER TABLE t REPLICA IDENTITY FULL"], ["ALTER TABLE t REPLICA IDENTITY USING INDEX t_pkey"]])
def test_a_key_that_is_still_the_same_goes_on(src, statements):
    src.sql(KEYED, FILL_KEYED)
    src.cdc.init(["t"])
    src.sql(*statements, "DELETE FROM t WHERE id = 7", "UPDATE t SET id = 500 WHERE id = 8", "UPDATE t SET v = 'y' WHERE id = 9")
    src.check("t")


def test_columns_a_key_only_includes_are_not_part_of_it(src):
    src.sql("CREATE TABLE t (v text, b int, x int, a int, PRIMARY KEY (a, b) INCLUDE (v))",
            "INSERT INTO t SELECT 'row ' || i, i, i, i % 3 FROM generate_series(1, 100) i")
    src.cdc.init(["t"])
    assert state.load(src.lake.settings.warehouse).keys == {"t": [1, 3]}
    assert [c.name for c in sources.table_schema(src.lake.settings, "t") if c.key] == ["b", "a"]      # the Tables page
    src.sql("DELETE FROM t WHERE b = 1", "UPDATE t SET v = 'new' WHERE b = 2", "UPDATE t SET b = 500 WHERE b = 3")
    src.check("t")


def test_doctor_and_register_know_about_replicated_tables(src):
    src.sql(SIMPLE, FILL)
    src.lake.convert("t")
    src.lake.register("t", "iceberg")
    with pytest.raises(CDCError, match="already exists"):
        src.cdc.init(["t"])
    src.cdc.init(["t"], replace=True)
    src.lake.convert("t")                              # a newer Parquet copy doesn't make this table stale
    with pytest.raises(ValueError, match="cdc drop"):
        src.lake.register("t", "iceberg")
    from pg2lake.copies.details import lakehouse
    from pg2lake.doctor import health, maintenance

    src.sql("UPDATE t SET v = 'x' WHERE id = 5")
    src.cdc.run_once()
    tbl = lakehouse.get_catalog(src.lake.settings).load_table((src.schema, "t"))
    facts = health.gather(tbl, name="t")
    r = maintenance.apply(src.lake.settings, "t", maintenance.plan(facts, health.diagnose(facts)))
    assert r.verified and not r.rolled_back
    src.sql("UPDATE t SET v = 'y' WHERE id = 6")       # replication goes on after the rewrite
    src.cdc.run_once()
    src.lake.close()
    assert [x["ok"] for x in src.lake.verify("t") if "iceberg" in x["target"].lower()] == [True]
    with state.lock(src.lake.settings.warehouse), pytest.raises(ValueError, match="Another pg2lake process"):
        src.cdc.run_once()


def test_replaced_files_are_deleted_after_the_retention(src):
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], retention_s=0)
    data = src.lake.settings.warehouse / src.schema / "t" / "data"
    for i in range(4):
        src.sql(f"UPDATE t SET v = '{i}' WHERE id = 5")
        src.cdc.run_once()
        time.sleep(.01)
    assert len(list(data.rglob("*.parquet"))) <= 3
    src.same("t")


def test_failed_and_killed_init_leave_nothing_behind(src, monkeypatch):
    src.sql(SIMPLE, FILL)
    with monkeypatch.context() as m:
        m.setattr(iceberg, "write_snapshots", lambda *_: (_ for _ in ()).throw(RuntimeError("disk full")))
        with pytest.raises(RuntimeError):
            src.cdc.init(["t"])
        assert src.slots() == 0 and state.load(src.lake.settings.warehouse) is None
        m.setattr(src.cdc, "_undo", lambda *_: None)   # killed: nothing cleans up
        with pytest.raises(RuntimeError):
            src.cdc.init(["t"])
    assert src.slots() == 1
    src.cdc.init(["t"])
    src.check("t")


def test_init_that_fails_while_planning_says_why(src, monkeypatch):
    """Nothing has a name in Postgres yet, so clean-up must not try to remove it, which would hide the real error."""
    src.sql(SIMPLE, FILL)
    with monkeypatch.context() as m:
        m.setattr(src.cdc, "_other_plans", lambda: (_ for _ in ()).throw(RuntimeError("the real cause")))
        with pytest.raises(RuntimeError, match="the real cause"):
            src.cdc.init(["t"])
    warehouse = src.lake.settings.warehouse
    assert src.slots() == 0 and state.load(warehouse) is None
    assert catalog.claim(warehouse, "another database", "2")    # the folder is free again
    catalog.release(warehouse)
    src.cdc.init(["t"])
    src.check("t")


def test_check_names_what_is_missing(src):
    src.sql("CREATE TABLE odd (id int PRIMARY KEY, i interval)",
            "CREATE TABLE gen (id int PRIMARY KEY, g int GENERATED ALWAYS AS (id) STORED)",
            "CREATE TABLE parts (id int PRIMARY KEY) PARTITION BY RANGE (id)", "CREATE UNLOGGED TABLE un (id int PRIMARY KEY)", SIMPLE)
    got = {c.name: (c.ok, c.detail) for c in src.cdc.check(["odd", "gen", "parts", "un", "t", "nope"])}
    assert got["wal_level"] == (True, "logical") and got["table t"] == (True, "key: id")
    for table, reason in {"odd": "interval", "gen": "generated",
                          "parts": "partitioned", "un": "unlogged", "nope": "not found"}.items():
        ok, detail = got[f"table {table}"]
        assert not ok and reason in detail
    with pytest.raises(CDCError, match="interval"):
        src.cdc.init(["odd"])
    assert src.slots() == 0


def test_infinite_dates_come_and_go(src):
    """Also as the key, which finds the row to replace. Another table of the same replication goes on too."""
    src.sql("CREATE TABLE t (until date PRIMARY KEY, at timestamptz, n int)", "CREATE TABLE other (id int PRIMARY KEY)",
            "INSERT INTO t VALUES ('infinity', '-infinity', 1), ('2024-01-02', now(), 2)")
    src.cdc.init(["t", "other"])
    src.same("t")
    src.sql("UPDATE t SET n = 3 WHERE until = 'infinity'", "INSERT INTO t VALUES ('-infinity', 'infinity', 4), ('9999-12-31', NULL, 5)",
            "INSERT INTO t VALUES ('0044-03-15 BC', '0044-03-15 00:00+00 BC', 6)", "INSERT INTO other VALUES (1)")
    src.check("t", "other")
    src.sql("UPDATE t SET until = '2025-01-01' WHERE until = 'infinity'", "DELETE FROM t WHERE until IN ('-infinity', '0044-03-15 BC')")
    src.check("t")
    assert src.lake.sql("SELECT n FROM t ORDER BY n", target="iceberg") == [{"n": 2}, {"n": 3}, {"n": 5}]


def test_start_runs_until_stop(src):
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"], every_s=.2)
    seen = []

    def on_run(r):
        seen.append(r)
        if len(seen) == 1:
            src.sql("DELETE FROM t WHERE id < 100")
        elif len(seen) == 3:
            src.cdc.stop()

    src.cdc.start(on_run)
    assert seen[1]["tables"]["t"]["changes"] == 99
    src.same("t")


def test_drop_keeps_the_copy(src):
    src.sql(SIMPLE, FILL)
    src.cdc.init(["t"])
    assert src.cdc.drop() == ["t"]
    assert src.slots() == 0
    src.same("t")
    with pytest.raises(CDCError, match="not set up"):
        src.cdc.run_once()


# ---------------------------------------------------------------- tables that change names

SWAP = ["ALTER TABLE t RENAME TO between", "ALTER TABLE u RENAME TO t", "ALTER TABLE between RENAME TO u"]
NEW_T = ["ALTER TABLE t RENAME TO old", "CREATE TABLE t (LIKE old INCLUDING ALL)", "INSERT INTO t VALUES (1, 'new', 1)"]
TO_U = "INSERT INTO u VALUES (9999, 'x', 1)"
WHOLE_ROWS = SIMPLE.replace(" PRIMARY KEY", "")


def two_alike(src, create=SIMPLE):
    """Replicates t and u, with the same columns and other rows. Not in the order of their names or ids."""
    src.sql(create, FILL, "CREATE TABLE u (LIKE t INCLUDING ALL)", "INSERT INTO u SELECT i, 'u ' || i, i FROM generate_series(1, 30) i")
    src.cdc.init(["u", "t"])


def forget_ids(src):
    """Makes the plan one from before the ids were saved."""
    p = state.load(src.lake.settings.warehouse)
    assert p.published
    p.published = {}
    state.save(src.lake.settings.warehouse, p)


@pytest.mark.parametrize("create", [SIMPLE, WHOLE_ROWS], ids=["key", "whole rows"])
@pytest.mark.parametrize("statements, message, message_old", [
    ([*SWAP, TO_U, *SWAP], "was renamed to .*, at least for a while", "was renamed to .*, at least for a while"),
    ([*SWAP, TO_U], "no longer the table that was copied", "Since the first copy, names of the tables u, t were swapped"),
    (SWAP, "no longer the table that was copied", "Since the first copy, names of the tables u, t were swapped"),
    (NEW_T, "No longer published: t", "No longer published: t"),
    ([*NEW_T, "ALTER TABLE t REPLICA IDENTITY FULL", "ALTER PUBLICATION {p} DROP TABLE old", "ALTER PUBLICATION {p} ADD TABLE t"],
     "no longer the table that was copied", "Since the first copy, names of the tables u, t were swapped"),
    (["ALTER PUBLICATION {p} DROP TABLE t", "DELETE FROM t WHERE id = 1", "ALTER PUBLICATION {p} ADD TABLE t"],
     "t was taken out of the publication", "or the publication .* was changed"),
], ids=["swapped for a while", "swapped, insert", "swapped", "replaced", "replaced and published", "taken out"])
@pytest.mark.parametrize("old_plan", [False, True], ids=["ids", "no ids"])
def test_a_table_that_is_no_longer_the_one_copied(src, create, statements, message, message_old, old_plan):
    """Replication stops with the reason, applies nothing, and stays stopped."""
    two_alike(src, create)
    if old_plan:
        forget_ids(src)
    before = src.cdc.status()
    src.sql(*(s.format(p=before["publication"]) for s in statements))
    for _ in range(2):                                 # and it stays stopped
        with pytest.raises(NeedsNewCopy, match=message_old if old_plan else message):
            src.cdc.run_once()
    assert src.cdc.status()["position"] == before["position"]
    with pytest.raises(NeedsNewCopy):
        src.cdc.pending()


def test_a_new_copy_after_a_swap(src):
    """Copying again takes the tables as they are named now, and replication goes on from there."""
    two_alike(src)
    src.sql(*SWAP, TO_U)
    with pytest.raises(NeedsNewCopy):
        src.cdc.run_once()
    src.cdc.start_over()
    src.sql("DELETE FROM u WHERE id = 9999", "UPDATE t SET v = 'y' WHERE id = 2")
    src.check("t", "u")


@pytest.mark.parametrize("old_plan", [False, True], ids=["ids", "no ids"])
def test_names_that_are_back_before_a_change_go_on(src, old_plan):
    """A swap or replacement that was undone before any row changed doesn't stop anything."""
    two_alike(src)
    if old_plan:
        forget_ids(src)
    src.sql(*SWAP, *SWAP, *NEW_T, "DROP TABLE t", "ALTER TABLE old RENAME TO t", TO_U, "UPDATE t SET v = 'y' WHERE id = 2")
    src.check("t", "u")


def test_a_plan_without_ids_goes_on_and_gets_them(src):
    """An older plan gets the same ids that a new one saves, without a new copy."""
    two_alike(src)
    saved = state.load(src.lake.settings.warehouse).published
    forget_ids(src)
    src.sql(TO_U)
    assert len(src.cdc.pending()) == 1
    src.check("t", "u")
    p = state.load(src.lake.settings.warehouse)
    assert p.published == saved and not p.ready_made
    src.cdc.drop()                                     # its publication is still recognised as pg2lake's own
    assert not src.con.execute("SELECT 1 FROM pg_publication WHERE pubname = %s", (p.publication,)).fetchall()


def test_a_plan_without_ids_and_more_tables_in_the_publication(src):
    """One that somebody added, and one that Postgres adds by itself because it inherits."""
    src.sql(SIMPLE, FILL, "CREATE TABLE child (PRIMARY KEY (id)) INHERITS (t)", "CREATE TABLE u (LIKE t INCLUDING ALL)",
            "CREATE TABLE more (id int PRIMARY KEY)")
    src.cdc.init(["u", "t"])
    forget_ids(src)
    src.sql(f"ALTER PUBLICATION {src.cdc.status()['publication']} ADD TABLE more", TO_U, "UPDATE t SET v = 'y' WHERE id = 2")
    src.check("t", "u")
    src.sql("INSERT INTO more VALUES (1)")             # ignoring it could hide a mistake
    with pytest.raises(NeedsNewCopy, match="more is not one of the replicated tables"):
        src.cdc.run_once()


@pytest.mark.parametrize("order", [["t", "u", "child"], ["t", "child", "u"]], ids=["child last", "child second"])
@pytest.mark.parametrize("swapped", [False, True], ids=["unchanged", "swapped"])
def test_a_plan_without_ids_and_a_table_that_inherits(src, order, swapped):
    """Postgres's catalog has the same order for both plans, so a swap can't be told from none: it stops, until there is a new copy."""
    src.sql(SIMPLE, FILL, "CREATE TABLE child (PRIMARY KEY (id)) INHERITS (t)", "CREATE TABLE u (LIKE t INCLUDING ALL)",
            TO_U, "INSERT INTO child VALUES (5001, 'c', 1)")
    src.cdc.init(order)
    src.check(*order)                                  # with ids it is no problem
    forget_ids(src)
    if swapped:
        src.sql("ALTER TABLE u RENAME TO between", "ALTER TABLE child RENAME TO u", "ALTER TABLE between RENAME TO child")
    with pytest.raises(NeedsNewCopy, match="inherits from another replicated table"):
        src.cdc.run_once()
    src.cdc.start_over()
    src.sql("INSERT INTO t VALUES (6001, 'y', 1)")      # not into the one that inherits: its rows would count as t's too
    src.check(*order)


@pytest.mark.parametrize("when", ["before the snapshot", "after the first check"])
def test_a_swap_during_the_first_copy(src, monkeypatch, when):
    """Both checks are needed. Putting the names back meanwhile isn't possible: Postgres locks a table that is being copied."""
    src.sql(SIMPLE, FILL, "CREATE TABLE u (LIKE t INCLUDING ALL)")
    create, write = postgres.create_slot, iceberg.write_snapshots
    steps = []

    def slot(*args):
        """A slot that begins after a swap."""
        steps.append("slot")
        if when == "before the snapshot":
            src.sql(*SWAP)
        return create(*args)

    def copy(*args):
        """The copy, just after a swap: it reads each table under the other one's name."""
        steps.append("copy")
        src.sql(*SWAP)
        return write(*args)

    with monkeypatch.context() as m:
        m.setattr(postgres, "create_slot", slot)
        m.setattr(iceberg, "write_snapshots", copy)
        with pytest.raises(ValueError, match="changed during the first copy: .* no longer the table that was copied.* Try again"):
            src.cdc.init(["t", "u"])
    assert steps == (["slot"] if when == "before the snapshot" else ["slot", "copy"])
    assert src.slots() == 0 and state.load(src.lake.settings.warehouse) is None
    src.cdc.init(["t", "u"])
    src.same("t", "u")
