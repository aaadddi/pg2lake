"""Values read from MySQL's binlog must be exactly those of the first copy (sources/mysql/row_values.py, json_binary.py).

The tests with a server need a disposable MySQL (not MariaDB) whose user may change settings, else they are skipped:

    PG2LAKE_TEST_MYSQL="host=127.0.0.1 port=53306 user=root password=test"
"""

import datetime as dt
import json
import os
import random
from decimal import Context, Decimal

import pyarrow as pa
import pytest

pymysql = pytest.importorskip("pymysql")
pytest.importorskip("pymysqlreplication")

from pymysqlreplication import BinLogStreamReader  # noqa: E402

from pg2lake.cdc.values import typed_sql  # noqa: E402
from pg2lake.connection.config import make_settings  # noqa: E402
from pg2lake.connection.duck import connect_with_source  # noqa: E402
from pg2lake.copies.export import portable_columns  # noqa: E402
from pg2lake.sources.mysql import json_binary, row_values, source  # noqa: E402

URL = os.environ.get("PG2LAKE_TEST_MYSQL")
needs_mysql = pytest.mark.skipif(not URL, reason="set PG2LAKE_TEST_MYSQL to a disposable MySQL")
R = random.Random(7)


# ---------------------------------------------------------------- without a server


@pytest.mark.parametrize(
    "args, part",
    [
        (("int", "int unsigned", None), None),
        (("json", "json", None), None),
        (("time", "time(6)", None), None),
        (("decimal", "decimal(38,10)", None), None),
        (("decimal", "decimal(39,0)", None), "38 digits"),
        (("varchar", "varchar(9)", "latin1"), None),
        (("varchar", "varchar(9)", "utf16"), "utf16"),
        (("text", "text", "gbk"), None),
        (("enum", "enum('a','ß')", "utf8mb4"), None),
        (("enum", "enum('a','ß')", "latin1"), "special letters"),
        (("set", "set('a','b')", "latin1"), None),
        (("point", "point", None), "type point"),
        (("vector", "vector(3)", None), "vector"),
    ],
)
def test_what_is_refused(args, part):
    """Rare types are refused by name, everything else is allowed."""
    found = row_values.problem(*args)
    assert found is None if part is None else part in found


@pytest.mark.parametrize(
    "number, text",
    [
        (0.0, "0.0"),
        (-0.0, "-0.0"),
        (1e14, "100000000000000.0"),
        (1e15, "1e15"),
        (1e-15, "0.000000000000001"),
        (1e-16, "1e-16"),
        (-1.5e-20, "-1.5e-20"),
        (123456789.125, "123456789.125"),
        (1.7976931348623157e308, "1.7976931348623157e308"),
        (0.1, "0.1"),
    ],
)
def test_numbers_in_json(number, text):
    """MySQL changes to exponents at other places than Python."""
    assert json_binary.double_text(number) == text


def test_an_empty_json_document():
    """MySQL itself reads one as null."""
    assert json_binary.to_text(b"") == "null"


# ---------------------------------------------------------------- against a server


@pytest.fixture(scope="module")
def db():
    """A connection to an empty database. The log's extra column information is turned on, and put back afterwards."""
    parts = source._parse(URL)
    login = {"host": parts["host"], "port": int(parts["port"]), "user": parts["user"], "password": parts["password"]}
    con = pymysql.connect(**login, charset="utf8mb4", autocommit=True, init_command="SET sql_mode = '', time_zone = '+00:00'")
    con.login, con.name = login, f"pg2lake_values_{os.getpid()}"
    with con.cursor() as c:
        c.execute("SELECT VERSION(), @@GLOBAL.log_bin")
        version, logging = c.fetchone()
        if "MariaDB" in version or not logging:
            pytest.skip("needs MySQL with its binlog on")
        c.execute("SELECT @@GLOBAL.binlog_row_metadata")
        before = c.fetchone()[0]
        c.execute("SET GLOBAL binlog_row_metadata = 'FULL'")
        c.execute(f"CREATE DATABASE {con.name} CHARACTER SET utf8mb4")
        c.execute(f"USE {con.name}")
        try:
            yield con
        finally:
            c.execute(f"DROP DATABASE {con.name}")
            c.execute(f"SET GLOBAL binlog_row_metadata = '{before}'")
    con.close()


def execute(db, sql: str, *args):
    """Run one statement and return its rows."""
    with db.cursor() as c:
        c.execute(sql, args or None)
        return c.fetchall()


def position(db) -> tuple:
    """(file, position) of the end of the binlog."""
    with db.cursor() as c:
        try:
            c.execute("SHOW BINARY LOG STATUS")
        except pymysql.err.ProgrammingError:  # before 8.2
            c.execute("SHOW MASTER STATUS")
        return c.fetchone()[:2]


def changes(db, start: tuple, table: str) -> list:
    """[(old, new)] of a table since `start`."""
    stream = BinLogStreamReader(
        connection_settings=db.login,
        server_id=R.randint(10**6, 10**9),
        log_file=start[0],
        log_pos=start[1],
        resume_stream=True,
        only_events=row_values.ROW_EVENTS,
        only_schemas=[db.name],
        only_tables=[table],
    )
    try:
        return [row for event in stream for row in row_values.read_rows(event)]
    finally:
        stream.close()


def differences(db, table: str, start: tuple) -> list:
    """Replay a table's changes since it was empty, convert them like replication does, and compare each value with the
    first copy's: [(column, copy, log)]. The first column is the key."""
    rows = {}
    for old, new in changes(db, start, table):
        if old:
            assert rows.pop(old[0]) == old  # the old row must be what was there, in every column
        if new:
            rows[new[0]] = new
    settings = make_settings(URL, schema=db.name, kind="mysql")
    con = connect_with_source(settings)
    try:
        src = f'src."{db.name}"."{table}"'
        as_copied, _ = portable_columns(con, src, {})
        replaced = ", ".join(f'{sql} AS "{name}"' for name, sql in as_copied.items())
        con.execute(f"CREATE TABLE copy AS SELECT *{f' REPLACE ({replaced})' if replaced else ''} FROM {src}")
        columns = [(name, kind) for name, kind, *_ in con.execute("DESCRIBE copy").fetchall()]
        con.register(
            "log", pa.table({name: pa.array([r[i] for r in rows.values()], pa.string()) for i, (name, _) in enumerate(columns)})
        )
        typed = ", ".join(f'{typed_sql(chr(34) + name + chr(34), kind)} AS "{name}"' for name, kind in columns)
        con.execute(f"CREATE TABLE logged AS SELECT {typed} FROM log")
        key, found = columns[0][0], []
        assert con.execute("SELECT (SELECT count(*) FROM copy), (SELECT count(*) FROM logged)").fetchone() == (
            len(rows),
            len(rows),
        )
        for name, _ in columns:
            found += [
                (name, *r)
                for r in con.execute(
                    f'SELECT c."{name}", l."{name}" FROM copy c LEFT JOIN logged l USING ("{key}") '
                    f'WHERE c."{name}" IS DISTINCT FROM l."{name}" LIMIT 3'
                ).fetchall()
            ]
        return found
    finally:
        con.close()


def text(longest: int) -> str:
    """Letters that need care: quotes, zero bytes, spaces, and up to four bytes long."""
    return "".join(R.choice("ab \\'\"\n\0é日😀%_") for _ in range(R.randint(0, longest)))


def digits(count: int) -> str:
    """The decimals of a time, or nothing."""
    return f".{R.randrange(10**count):0{count}}" if count else ""


def clock(count: int = 0) -> str:
    """A time of the day."""
    return f"{R.randint(0, 23):02}:{R.randint(0, 59):02}:{R.randint(0, 59):02}{digits(count)}"


def day() -> str:
    """A date in MySQL's range, sometimes 0000-00-00."""
    return "0000-00-00" if R.random() < 0.05 else str(dt.date(1000, 1, 1) + dt.timedelta(R.randrange(3287181)))


def stamp(count: int = 0) -> str:
    """A TIMESTAMP, sometimes 0000-00-00."""
    return (
        "0000-00-00"
        if R.random() < 0.05
        else f"{dt.datetime(1970, 1, 2) + dt.timedelta(seconds=R.randrange(2**31 - 10**6))}{digits(count)}"
    )


def span(count: int = 0) -> str:
    """A TIME of up to 838 hours, also negative."""
    return f"{R.choice(['', '-'])}{R.choice([0, R.randint(0, 837)])}:{R.randint(0, 59):02}:{R.randint(0, 59):02}{digits(count)}"


def number(precision: int, scale: int) -> Decimal:
    """A decimal with up to this many digits."""
    return Decimal(R.randrange(-(10**precision) + 1, 10**precision)).scaleb(-scale, Context(prec=60))


TYPES = {
    "tinyint": lambda: R.randint(-128, 127),
    "tinyint unsigned": lambda: R.getrandbits(8),
    "tinyint(1)": lambda: R.choice([0, 1, 5, -1]),
    "smallint": lambda: R.randint(-(2**15), 2**15 - 1),
    "smallint unsigned": lambda: R.getrandbits(16),
    "mediumint": lambda: R.randint(-(2**23), 2**23 - 1),
    "mediumint unsigned": lambda: R.getrandbits(24),
    "int": lambda: R.randint(-(2**31), 2**31 - 1),
    "int unsigned": lambda: R.getrandbits(32),
    "bigint": lambda: R.randint(-(2**63), 2**63 - 1),
    "bigint unsigned": lambda: R.getrandbits(64),
    "decimal(38,10)": lambda: number(38, 10),
    "decimal(7,3)": lambda: number(7, 3),
    "decimal(20,0)": lambda: number(20, 0),
    "decimal(5,5)": lambda: number(5, 5),
    "float": lambda: R.choice([R.random(), R.uniform(-1e30, 1e30), R.uniform(-1e-30, 1e-30), R.randint(-(10**8), 10**8), -0.0]),
    "double": lambda: R.uniform(-1, 1) * 10.0 ** R.randint(-300, 300),
    "bit(1)": lambda: R.getrandbits(1),
    "bit(12)": lambda: R.getrandbits(12),
    "bit(64)": lambda: R.getrandbits(64),
    "year": lambda: R.choice([0, 1901, 2155, R.randint(1901, 2155)]),
    "date": day,
    "datetime": lambda: f"{day()} {clock()}".replace("0000-00-00", "2000-01-01"),
    "datetime(3)": lambda: f"2024-02-29 {clock(3)}",
    "datetime(6)": lambda: f"{day()} {clock(6)}".replace("0000-00-00", "9999-12-31"),
    "timestamp null": stamp,
    "timestamp(1) null": lambda: stamp(1),
    "timestamp(6) null": lambda: stamp(6),
    "time": span,
    "time(1)": lambda: span(1),
    "time(2)": lambda: span(2),
    "time(3)": lambda: span(3),
    "time(4)": lambda: span(4),
    "time(5)": lambda: span(5),
    "time(6)": lambda: span(6),
    "char(9)": lambda: text(9),
    "varchar(30)": lambda: text(30),
    "varchar(300)": lambda: text(300),
    "text": lambda: text(300),
    "longtext": lambda: text(9) * R.choice([1, 1, 1, 9000]),
    "varchar(30) collate utf8mb4_bin": lambda: text(30),
    "char(9) character set latin1": lambda: "".join(R.choice("aé€ß ") for _ in range(R.randint(0, 9))),
    "text character set latin1": lambda: "".join(R.choice("aé€ß ") for _ in range(R.randint(0, 99))),
    "binary(6)": lambda: R.randbytes(R.randint(0, 6)),
    "varbinary(20)": lambda: R.randbytes(R.randint(0, 20)),
    "varbinary(300)": lambda: R.randbytes(R.randint(0, 300)),
    "blob": lambda: R.randbytes(R.randint(0, 300)),
    "enum('a','b','c,d','é')": lambda: R.choice(["a", "b", "c,d", "é", "none of them"]),
    "set('b','a','é','x')": lambda: ",".join(R.sample(["b", "a", "é", "x"], R.randint(0, 4))),
}


@needs_mysql
def test_every_type(db):
    """Random rows of every type, with NULLs, updates and deletes, and a column MySQL computes."""
    names = [f"c{i}" for i in range(len(TYPES))]
    execute(
        db,
        "CREATE TABLE every (id INT PRIMARY KEY, "
        + ", ".join(f"{n} {t}" for n, t in zip(names, TYPES))
        + ", twice BIGINT AS (id * 2) VIRTUAL)",
    )

    def row():
        """A value or NULL for each type."""
        return [None if R.random() < 0.05 else make() for make in TYPES.values()]

    start = position(db)
    for low in range(0, 1500, 100):
        with db.cursor() as c:
            c.executemany(
                f"INSERT INTO every (id, {', '.join(names)}) VALUES (%s{', %s' * len(names)})",
                [[i, *row()] for i in range(low, low + 100)],
            )
    for i in R.sample(range(1500), 300):
        execute(db, f"UPDATE every SET {', '.join(f'{n} = %s' for n in names)} WHERE id = %s", *row(), i)
    execute(db, "DELETE FROM every WHERE id % 7 = 0")
    kinds = dict(zip(names, TYPES))
    assert [(kinds.get(n, n), a, b) for n, a, b in differences(db, "every", start)] == []


@needs_mysql
@pytest.mark.parametrize(
    "charset, letters",
    [
        ("latin1", [bytes([i]) for i in range(256)]),  # Python's cp1252 doesn't know five of them
        ("cp1251", [bytes([i]) for i in range(256) if i != 0x98]),  # which isn't a letter
        ("gbk", [text.encode("gbk") for text in map(chr, range(0x4E00, 0x9FA6))]),
    ],
)
def test_every_letter(db, charset, letters):
    """All letters of the character sets with their own table."""
    execute(db, f"CREATE TABLE letters_{charset} (id INT PRIMARY KEY, t VARCHAR(9) CHARACTER SET {charset})")
    start = position(db)
    for low in range(0, len(letters), 1000):
        execute(
            db,
            f"INSERT INTO letters_{charset} VALUES "
            + ", ".join(f"({low + i}, _{charset} X'{letter.hex()}')" for i, letter in enumerate(letters[low : low + 1000])),
        )
    assert differences(db, f"letters_{charset}", start) == []


@needs_mysql
def test_every_collation_is_known(db):
    """The library has a list of collations. One that is missing would stop the replication of its columns."""
    from pymysqlreplication.row_event import find_charset

    for number, name, charset in execute(db, "SELECT id, collation_name, character_set_name FROM information_schema.collations"):
        if charset in row_values._ENCODINGS:
            assert find_charset(str(number))[1] == name


def document(depth: int = 0):
    """A random JSON value."""
    if depth < 4 and (kind := R.random()) < 0.5:
        size = range(R.randint(0, 5))
        return {text(9): document(depth + 1) for _ in size} if kind < 0.3 else [document(depth + 1) for _ in size]
    return R.choice(
        [
            text(12),
            True,
            False,
            None,
            R.randint(-5, 5),
            R.randint(-(2**63), 2**64 - 1),
            R.randint(-70000, 70000),
            R.random(),
            0.0,
            -0.0,
            float(R.randint(0, 99)),
            R.uniform(-1, 1) * 10.0 ** R.randint(-300, 300),
            R.uniform(-1, 1) * 10.0 ** R.randint(13, 18),              # where MySQL begins to write exponents
            10.0 ** R.randint(-20, 25),
        ]
    )


@needs_mysql
def test_json(db):
    """Random documents, large ones, every control character, and the values JSON itself doesn't have. An empty column and
    a JSON null stay different."""
    execute(db, "CREATE TABLE docs (id INT PRIMARY KEY, v JSON)")
    start = position(db)
    docs = [document() for _ in range(3000)]
    docs += [
        None,
        {},
        [],
        "".join(map(chr, range(128))),
        {"k": "z" * 70000, "n": list(range(30000)), "o": {"a": 1, "b": [2**31, -(2**31), True]}},
        [{"a": i, "b": str(i)} for i in range(9000)],
        "x" * 127,
        "x" * 128,
        "x" * 20000,
    ]
    for low in range(0, len(docs), 200):
        with db.cursor() as c:
            c.executemany(
                "INSERT INTO docs VALUES (%s, %s)",
                [(low + i, json.dumps(d, ensure_ascii=False)) for i, d in enumerate(docs[low : low + 200])],
            )
    odd = [
        "NULL",
        "CAST(NULL AS JSON)",
        *(
            f"JSON_ARRAY({v}, JSON_OBJECT('k', {v}))"
            for v in [
                "DATE'2024-02-29'",
                "TIMESTAMP'2024-02-29 01:02:03'",
                "TIMESTAMP'9999-12-31 23:59:59.999999'",
                "TIME'-10:11:12.5'",
                "TIME'838:59:59'",
                "TIME'00:00:00'",
                "X'00FF'",
                "X''",
                "b'101'",
                "ST_GeomFromText('POINT(1 2.5)')",
                "CAST(2024 AS YEAR)",
                *(
                    f"CAST('{number(p, s)}' AS DECIMAL({p},{s}))"
                    for p, s in [(5, 2), (65, 30), (9, 9), (10, 0), (18, 9), (38, 10), (1, 0)]
                    for _ in range(5)
                ),
                "CAST('0' AS DECIMAL(5,2))",
                "CAST('-0.05' AS DECIMAL(5,2))",
            ]
        ),
    ]
    for i, value in enumerate(odd):
        execute(db, f"INSERT INTO docs VALUES ({len(docs) + i}, {value})")
    assert differences(db, "docs", start) == []
    logged = {new[0]: new[1] for _, new in changes(db, start, "docs")}
    assert (logged["3000"], logged[str(len(docs))]) == ("null", None)


@needs_mysql
def test_what_the_log_leaves_out_is_an_error(db):
    """Without column names, with incomplete rows, or with text it can't read, there is an error and never a wrong value."""
    execute(db, "CREATE TABLE partly (id INT PRIMARY KEY, a INT, b TEXT)")
    execute(db, "INSERT INTO partly VALUES (1, 1, 'x')")
    for setting, value, back in (
        ("SESSION binlog_row_image", "MINIMAL", "FULL"),
        ("GLOBAL binlog_row_metadata", "MINIMAL", "FULL"),
    ):
        start = position(db)
        execute(db, f"SET {setting} = '{value}'")
        try:
            execute(db, "UPDATE partly SET a = a + 1")
        finally:
            execute(db, f"SET {setting} = '{back}'")
        with pytest.raises(ValueError, match=setting.split()[1]):
            changes(db, start, "partly")
    execute(db, "CREATE TABLE wide (id INT PRIMARY KEY, t TEXT CHARACTER SET utf16)")
    start = position(db)
    execute(db, "INSERT INTO wide VALUES (1, 'é')")
    with pytest.raises(ValueError, match="utf16"):
        changes(db, start, "wide")
