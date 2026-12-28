"""Run a user's SELECT on MySQL itself, and say the same query in DuckDB's SQL for the copies.

  run_mysql       one read-only query on the server, timed
  to_duckdb_sql   MySQL's quoting and comments rewritten, so the same text runs on a copy

The query goes to the server as it is written, through DuckDB's `mysql_query`. The server runs it in a read-only
transaction, so it refuses to change anything, also from inside a function.
"""

import re
import time

from ...connection.config import Settings, redact
from ...connection.duck import connect
from ...query import compare
from . import source as mysql

# Strings, quoted names and comments, then single words and characters. Their contents never count as SQL.
_TOKEN = re.compile(r"""(?P<string>'(?:[^'\\]|\\.|'')*'|"(?:[^"\\]|\\.|"")*")|(?P<name>`(?:[^`]|``)*`)
                        |(?P<comment>/\*.*?\*/|--(?=\s|$)[^\n]*|\#[^\n]*)|(?P<word>\w+)|(?P<other>.)""", re.S | re.X)
_ESCAPES = {"n": "\n", "t": "\t", "r": "\r", "0": "\0", "b": "\b", "Z": "\x1a"}


def _tokens(sql: str) -> list[tuple[str, str]]:
    """The query as (kind, text), nothing left out."""
    return [(m.lastgroup, m[0]) for m in _TOKEN.finditer(sql)]


def _check(sql: str) -> str:
    """compare.check_sql, and no writing of files on the server, which a read-only transaction allows."""
    sql = compare.check_sql(sql)
    tokens = _tokens(sql)
    if any(kind == "comment" and text.startswith("/*!") for kind, text in tokens):
        raise compare.UnsafeQuery("MySQL runs what is inside /*! ... */ comments. Remove them.")
    if {"outfile", "dumpfile"} & {text.lower() for kind, text in tokens if kind == "word"}:
        raise compare.UnsafeQuery("INTO OUTFILE and INTO DUMPFILE write files on the server.")
    return sql


def _with_time_limit(sql: str, seconds: float) -> str:
    """Ask the server to stop the query after a while. The hint belongs to the outermost SELECT, after any WITH.
    MariaDB reads it as a comment."""
    out, depth, done = [], 0, False
    for kind, text in _tokens(sql):
        out.append(text)
        depth += (text == "(") - (text == ")")
        if not done and depth == 0 and kind == "word" and text.lower() == "select":
            out.append(f" /*+ MAX_EXECUTION_TIME({max(1, int(seconds * 1000))}) */")
            done = True
    return "".join(out)


def to_duckdb_sql(sql: str) -> str:
    """The same query for DuckDB: `name` -> "name", "text" -> 'text' with its escapes resolved, # comments -> --."""
    out = []
    for kind, text in _tokens(sql):
        if kind == "name":
            text = '"' + text[1:-1].replace("``", "`").replace('"', '""') + '"'
        elif kind == "string":
            quote, inner = text[0], text[1:-1]
            inner = re.sub(r"\\(.)|" + quote * 2, lambda m: _unescape(m, quote), inner, flags=re.S)
            text = "'" + inner.replace("'", "''") + "'"
        elif kind == "comment" and text.startswith("#"):
            text = "--" + text[1:]
        out.append(text)
    return "".join(out)


def _unescape(match: re.Match, quote: str) -> str:
    """What an escape inside a MySQL string means. \\% and \\_ keep their backslash, as in MySQL."""
    letter = match[1]
    if letter is None:                 # a doubled quote
        return quote
    return match[0] if letter in "%_" else _ESCAPES.get(letter, letter)


def run_mysql(settings: Settings, sql: str, runs: int = 3, timeout_s: float = 120, warmup: bool = False) -> compare.RunResult:
    """Run `sql` on MySQL `runs` times, like compare.run_postgres. Table names mean the connection's database."""
    res = compare.RunResult(engine="MySQL")
    try:
        sql = _with_time_limit(_check(sql), timeout_s)
        with connect() as con:
            mysql.attach(con, settings, database=settings.schema)
            for i in range(runs + warmup):
                start = time.perf_counter()
                result = con.execute("SELECT * FROM mysql_query('src', ?)", [sql])
                rows = result.fetchmany(compare.MAX_ROWS + 1)
                elapsed = time.perf_counter() - start
                res.columns = [d[0] for d in result.description]
                if len(rows) > compare.MAX_ROWS:
                    result.abort()
                if warmup and i == 0:
                    res.cold = elapsed
                else:
                    res.times.append(elapsed)
            res.truncated = len(rows) > compare.MAX_ROWS
            res.rows = rows[:compare.MAX_ROWS]
    except Exception as e:
        text = re.sub(r"\s*LINE 1: SELECT \* FROM mysql_query.*", "", str(e), flags=re.S)      # our wrapper, not their query
        text = text.replace("Binder Error: PREPARE error: Failed to prepare MySQL query: ", "")
        res.error = redact(text.strip(), settings.dsn, settings.kind)
    return res
