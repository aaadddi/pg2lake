"""Example queries, written so the same SQL runs on Postgres and DuckDB (TPC-H tables)."""

import re

PRESETS: dict[str, dict] = {
    "Revenue by ship mode": {
        "why": "Scans every line item and aggregates. Columnar storage reads only 3 of 16 columns.",
        "sql": """SELECT l_shipmode,
       SUM(l_extendedprice * (1 - l_discount)) AS revenue,
       COUNT(*) AS line_items
FROM lineitem
GROUP BY l_shipmode
ORDER BY revenue DESC""",
    },
    "TPC-H Q1: pricing summary report": {
        "why": "The classic analytics benchmark query: a big scan with many aggregates.",
        "sql": """SELECT l_returnflag, l_linestatus,
       SUM(l_quantity) AS sum_qty,
       SUM(l_extendedprice) AS sum_base_price,
       SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
       SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
       AVG(l_quantity) AS avg_qty,
       AVG(l_discount) AS avg_disc,
       COUNT(*) AS count_order
FROM lineitem
WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY
GROUP BY l_returnflag, l_linestatus
ORDER BY l_returnflag, l_linestatus""",
    },
    "TPC-H Q6: one year of discounted sales": {
        "why": "A date filter: partition pruning and min/max stats let the lakehouse skip most files.",
        "sql": """SELECT SUM(l_extendedprice * l_discount) AS revenue
FROM lineitem
WHERE l_shipdate >= DATE '1994-01-01'
  AND l_shipdate < DATE '1995-01-01'
  AND l_discount BETWEEN 0.05 AND 0.07
  AND l_quantity < 24""",
    },
    "Monthly revenue trend": {
        "why": "A typical dashboard query: group by month across the whole history.",
        "sql": """SELECT CAST(DATE_TRUNC('month', l_shipdate) AS DATE) AS month,
       SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM lineitem
GROUP BY 1
ORDER BY 1""",
    },
    "Top 10 customers by spend (join)": {
        "why": "A join plus aggregation across two tables.",
        "sql": """SELECT c.c_name, c.c_mktsegment, SUM(o.o_totalprice) AS total_spend, COUNT(*) AS orders
FROM customer c
JOIN orders o ON o.o_custkey = c.c_custkey
GROUP BY c.c_name, c.c_mktsegment
ORDER BY total_spend DESC
LIMIT 10""",
    },
    "Point lookup: one order's line items": {
        "why": "What Postgres is built for. With an index on l_orderkey, Postgres should win here. "
        "(Run sql/03_postgres_indexes.sql first.)",
        "sql": """SELECT *
FROM lineitem
WHERE l_orderkey = 32
ORDER BY l_linenumber""",
    },
}


def _tables_of(sql: str) -> set[str]:
    """Table names after FROM / JOIN (enough for the presets above, which use plain names)."""
    return set(re.findall(r"\b(?:from|join)\s+([a-z_]\w*)", sql, flags=re.I))


def for_tables(settings, tables: list[str]) -> dict[str, dict]:
    """Example queries that can run on `tables`: the TPC-H ones whose tables are all there, and for
    every other table a few built from its own columns (count, group by, monthly trend)."""
    have = set(tables)
    out = {n: p for n, p in PRESETS.items() if _tables_of(p["sql"]) <= have}
    covered = {t for p in out.values() for t in _tables_of(p["sql"])}
    for t in tables:
        if t not in covered:
            out.update(_generated(settings, t))
    return out


# Classified by substring, not exact match, so the same rules read Postgres's information_schema
# type names ("character varying", "double precision", "USER-DEFINED") and MySQL's ("varchar",
# "double", "enum") without a separate list per source kind.
_NUMBER_WORDS = ("int", "numeric", "decimal", "double", "real", "float")
_CATEGORY_WORDS = ("char", "text", "enum", "bool", "user-defined")


def _generated(settings, table: str) -> dict[str, dict]:
    """Examples for one table, from its column types and (where the source supports it) a hint
    at how many distinct values each column has (sources.distinct_hint)."""
    from .. import sources

    def q(name):
        return '"' + name.replace('"', '""') + '"'

    cols = sources.columns(settings, table)
    distinct = sources.distinct_hint(settings, table)   # {} where the source can't give one (e.g. MySQL)
    # A measure: something to add up. Ids are numbers too, but their sum means nothing.
    numbers = [c for c, t in cols if any(w in t.lower() for w in _NUMBER_WORDS) and not c.lower().endswith("id")]
    # With a distinct-count hint, prefer a column with a handful of values (not an id). Without
    # one, best-effort: any categorical column, so MySQL tables still get a GROUP BY example.
    groups = [c for c, t in cols if any(w in t.lower() for w in _CATEGORY_WORDS)
              and (not distinct or 2 <= distinct.get(c, 0) <= 50)]
    times = [c for c, t in cols if "date" in t.lower() or "time" in t.lower()]
    measure = f", SUM({q(numbers[0])}) AS total_{re.sub(r'[^A-Za-z0-9_]', '_', numbers[0])}" if numbers else ""

    out = {f"{table}: count rows": {
        "why": "The simplest scan. Columnar copies can answer it from metadata alone.",
        "sql": f"SELECT COUNT(*) AS n\nFROM {q(table)}"}}
    if groups:
        g = groups[0]
        out[f"{table}: by {g}"] = {
            "why": f"Groups the whole table by {g}. Columnar copies read only the columns used.",
            "sql": f"SELECT {q(g)}, COUNT(*) AS n{measure}\nFROM {q(table)}\nGROUP BY {q(g)}\nORDER BY n DESC"}
    if times:
        d = times[0]
        out[f"{table}: per month"] = {
            "why": f"A dashboard-style trend over {d} (months in UTC).",
            "sql": f"SELECT CAST(DATE_TRUNC('month', {q(d)}) AS DATE) AS month, COUNT(*) AS n{measure}\n"
                   f"FROM {q(table)}\nGROUP BY 1\nORDER BY 1"}
    return out
