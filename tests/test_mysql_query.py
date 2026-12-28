"""Rewriting and refusing MySQL queries, without a server. Running them: test_source_query.py."""

import duckdb
import pytest

from pg2lake.query.compare import UnsafeQuery
from pg2lake.sources.mysql import query as mysql_query


@pytest.mark.parametrize("mysql, expected", [
    ("SELECT `a``b`, `c\"d` FROM t", "SELECT \"a`b\", \"c\"\"d\" FROM t"),
    ("SELECT \"it's\", 'say \"hi\"'", "SELECT 'it''s', 'say \"hi\"'"),
    (r"SELECT 'a\'b', 'c''d', 'x\ny', '\\'", "SELECT 'a''b', 'c''d', 'x\ny', '\\'"),
    ("SELECT 1 # note `x`\n+ 1", "SELECT 1 -- note `x`\n+ 1"),
    ("SELECT '# no' /* `x` */ -- \"y\"", "SELECT '# no' /* `x` */ -- \"y\""),
    ("SELECT 5--1", "SELECT 5--1"),
    (r"SELECT 'x' LIKE '50\%'", r"SELECT 'x' LIKE '50\%'"),
])
def test_to_duckdb_sql(mysql, expected):
    assert mysql_query.to_duckdb_sql(mysql) == expected


def test_strings_mean_the_same_in_duckdb():
    sql = mysql_query.to_duckdb_sql(r'''SELECT "it's", 'a\'b', 'c''d', "tab\t", 'back\\slash' ''')
    assert duckdb.sql(sql).fetchall() == [("it's", "a'b", "c'd", "tab\t", "back\\slash")]


@pytest.mark.parametrize("sql, limited", [
    ("SELECT 1", "SELECT /*+ MAX_EXECUTION_TIME(1500) */ 1"),
    ("WITH a AS (SELECT 1) SELECT * FROM a", "WITH a AS (SELECT 1) SELECT /*+ MAX_EXECUTION_TIME(1500) */ * FROM a"),
    ("/* select */ select 'select'", "/* select */ select /*+ MAX_EXECUTION_TIME(1500) */ 'select'"),
])
def test_the_time_limit_is_on_the_outermost_select(sql, limited):
    assert mysql_query._with_time_limit(sql, 1.5) == limited


@pytest.mark.parametrize("sql", ["DELETE FROM t", "SELECT 1; DROP TABLE t", "SELECT 1 INTO OUTFILE '/tmp/x'",
                                 "SELECT 1 into dumpfile '/tmp/x'", "SELECT 1 /*!50000 INTO OUTFILE '/tmp/x' */", ""])
def test_refused(sql):
    with pytest.raises(UnsafeQuery):
        mysql_query._check(sql)


def test_words_in_strings_and_names_are_no_reason_to_refuse():
    assert mysql_query._check("SELECT 'outfile', `dumpfile` FROM t")
