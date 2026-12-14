"""Example queries, written so the same SQL runs on Postgres and DuckDB (TPC-H tables)."""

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
