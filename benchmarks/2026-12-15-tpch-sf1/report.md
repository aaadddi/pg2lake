# pg2lake benchmark: TPC-H SF1, M-series laptop

5 timed runs per query and target, after a separate first run; medians in milliseconds. Total time 330 s.

**Environment:** Darwin 27.3.0 arm64, 10 CPUs · Postgres 17.12 (Debian 17.12-1.pgdg13+1) · DuckDB 2.0.1 · chDB 4.5.1 · Spark 4.1.4 · pg2lake b4fa044

Every result matched Postgres (108 query × engine × target results).

## Storage

### customer (150,000 rows)

| format | data | files | avg file | metadata | meta files | write / register s | vs Postgres |
|---|---:|---:|---:|---:|---:|---:|---:|
| ORC | 7.2 MB | 1 | 7.2 MB | 0 B | 0 | 0.10 | 4.5× smaller |
| Parquet | 7.6 MB | 1 | 7.6 MB | 0 B | 0 | 0.14 | 4.2× smaller |
| Iceberg (Parquet) | 7.6 MB | 1 | 7.6 MB | 9.9 KB | 4 | 0.01 | 4.2× smaller |
| Delta Lake (Parquet) | 7.6 MB | 1 | 7.6 MB | 1.6 KB | 1 | 0.02 | 4.2× smaller |
| Arrow IPC / Feather | 9.2 MB | 1 | 9.2 MB | 0 B | 0 | 0.06 | 3.5× smaller |
| Vortex | 9.4 MB | 1 | 9.4 MB | 0 B | 0 | 0.17 | 3.4× smaller |
| Avro | 10.1 MB | 1 | 10.1 MB | 0 B | 0 | 1.02 | 3.2× smaller |
| Lance | 13.4 MB | 1 | 13.4 MB | 1.4 KB | 3 | 0.19 | 2.4× smaller |

### lineitem (6,001,215 rows)

| format | data | files | avg file | metadata | meta files | write / register s | vs Postgres |
|---|---:|---:|---:|---:|---:|---:|---:|
| Parquet | 141.5 MB | 7 | 20.2 MB | 0 B | 0 | 2.83 | 6.6× smaller |
| Iceberg (Parquet) | 141.5 MB | 7 | 20.2 MB | 17.3 KB | 5 | 0.33 | 6.6× smaller |
| Delta Lake (Parquet) | 141.5 MB | 7 | 20.2 MB | 9.0 KB | 1 | 0.09 | 6.6× smaller |
| ORC | 151.4 MB | 1 | 151.4 MB | 0 B | 0 | 5.01 | 6.2× smaller |
| Vortex | 160.7 MB | 1 | 160.7 MB | 0 B | 0 | 7.29 | 5.8× smaller |
| Avro | 226.2 MB | 1 | 226.2 MB | 0 B | 0 | 90.24 | 4.2× smaller |
| Arrow IPC / Feather | 228.9 MB | 1 | 228.9 MB | 0 B | 0 | 4.38 | 4.1× smaller |
| Lance | 268.4 MB | 1 | 268.4 MB | 2.5 KB | 3 | 4.65 | 3.5× smaller |

### orders (1,500,000 rows)

| format | data | files | avg file | metadata | meta files | write / register s | vs Postgres |
|---|---:|---:|---:|---:|---:|---:|---:|
| Parquet | 34.9 MB | 1 | 34.9 MB | 0 B | 0 | 0.32 | 7.3× smaller |
| Iceberg (Parquet) | 34.9 MB | 1 | 34.9 MB | 10.2 KB | 4 | 0.01 | 7.3× smaller |
| Delta Lake (Parquet) | 34.9 MB | 1 | 34.9 MB | 1.9 KB | 1 | 0.02 | 7.3× smaller |
| ORC | 35.9 MB | 1 | 35.9 MB | 0 B | 0 | 0.54 | 7.1× smaller |
| Vortex | 42.6 MB | 1 | 42.6 MB | 0 B | 0 | 0.40 | 6.0× smaller |
| Arrow IPC / Feather | 52.0 MB | 1 | 52.0 MB | 0 B | 0 | 0.27 | 4.9× smaller |
| Avro | 52.1 MB | 1 | 52.1 MB | 0 B | 0 | 10.83 | 4.9× smaller |
| Lance | 69.9 MB | 1 | 69.9 MB | 1.6 KB | 3 | 0.49 | 3.6× smaller |

## Queries

Median ms. **Bold** = fastest. ✗ = different result from Postgres.

### Revenue by ship mode

```sql
SELECT l_shipmode,
       SUM(l_extendedprice * (1 - l_discount)) AS revenue,
       COUNT(*) AS line_items
FROM lineitem
GROUP BY l_shipmode
ORDER BY revenue DESC
```

| format | DuckDB | ClickHouse | Spark |
|---|---:|---:|---:|
| Iceberg (Parquet) | 14.5 | 25.0 | 381.2 |
| Delta Lake (Parquet) | 13.4 | not supported | 378.7 |
| Parquet | 12.9 | 22.0 | 290.4 |
| ORC | 191.8 | 109.4 | 823.2 |
| Avro | 1,002.6 | 3,584.4 | 936.9 |
| Vortex | **4.6** | not supported | not supported |
| Lance | 38.3 | not supported | not supported |
| Arrow IPC / Feather | 29.9 | 79.7 | not supported |
| *Postgres* | 344.0 |  |  |

### TPC-H Q1: pricing summary report

```sql
SELECT l_returnflag, l_linestatus,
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
ORDER BY l_returnflag, l_linestatus
```

| format | DuckDB | ClickHouse | Spark |
|---|---:|---:|---:|
| Iceberg (Parquet) | 26.1 | 53.7 | 864.2 |
| Delta Lake (Parquet) | 24.0 | not supported | 816.3 |
| Parquet | 23.1 | 48.9 | 770.8 |
| ORC | 278.1 | 178.9 | 2,112.5 |
| Avro | 1,249.0 | 4,730.6 | 1,447.9 |
| Vortex | **22.5** | not supported | not supported |
| Lance | 666.2 | not supported | not supported |
| Arrow IPC / Feather | 59.4 | 124.3 | not supported |
| *Postgres* | 848.9 |  |  |

### TPC-H Q6: one year of discounted sales

```sql
SELECT SUM(l_extendedprice * l_discount) AS revenue
FROM lineitem
WHERE l_shipdate >= DATE '1994-01-01'
  AND l_shipdate < DATE '1995-01-01'
  AND l_discount BETWEEN 0.05 AND 0.07
  AND l_quantity < 24
```

| format | DuckDB | ClickHouse | Spark |
|---|---:|---:|---:|
| Iceberg (Parquet) | 5.2 | 9.6 | 82.5 |
| Delta Lake (Parquet) | 4.7 | not supported | 162.7 |
| Parquet | 3.9 | 7.9 | 86.3 |
| ORC | 170.0 | 26.6 | 127.3 |
| Avro | 1,083.4 | 4,099.4 | 685.8 |
| Vortex | **2.0** | not supported | not supported |
| Lance | 30.8 | not supported | not supported |
| Arrow IPC / Feather | 25.2 | 46.6 | not supported |
| *Postgres* | 164.0 |  |  |

### Monthly revenue trend

```sql
SELECT CAST(DATE_TRUNC('month', l_shipdate) AS DATE) AS month,
       SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM lineitem
GROUP BY 1
ORDER BY 1
```

| format | DuckDB | ClickHouse | Spark |
|---|---:|---:|---:|
| Iceberg (Parquet) | 25.9 | 18.9 | 370.5 |
| Delta Lake (Parquet) | 25.6 | not supported | 405.2 |
| Parquet | 23.5 | 16.5 | 325.6 |
| ORC | 127.9 | 101.1 | 842.8 |
| Avro | 1,084.2 | 3,556.4 | 954.0 |
| Vortex | **13.9** | not supported | not supported |
| Lance | 107.3 | not supported | not supported |
| Arrow IPC / Feather | 27.8 | 45.2 | not supported |
| *Postgres* | 598.5 |  |  |

### Top 10 customers by spend (join)

```sql
SELECT c.c_name, c.c_mktsegment, SUM(o.o_totalprice) AS total_spend, COUNT(*) AS orders
FROM customer c
JOIN orders o ON o.o_custkey = c.c_custkey
GROUP BY c.c_name, c.c_mktsegment
ORDER BY total_spend DESC
LIMIT 10
```

| format | DuckDB | ClickHouse | Spark |
|---|---:|---:|---:|
| Iceberg (Parquet) | 20.0 | 42.0 | 562.7 |
| Delta Lake (Parquet) | 20.1 | not supported | 450.2 |
| Parquet | 18.6 | 38.7 | 347.9 |
| ORC | 63.8 | 57.7 | 662.8 |
| Avro | 206.8 | 807.8 | 528.5 |
| Vortex | **14.5** | not supported | not supported |
| Lance | 31.4 | not supported | not supported |
| Arrow IPC / Feather | 22.2 | 35.9 | not supported |
| *Postgres* | 1,215.3 |  |  |

### Point lookup: one order's line items

```sql
SELECT *
FROM lineitem
WHERE l_orderkey = 32
ORDER BY l_linenumber
```

| format | DuckDB | ClickHouse | Spark |
|---|---:|---:|---:|
| Iceberg (Parquet) | 10.4 | 8.2 | 166.0 |
| Delta Lake (Parquet) | 10.0 | not supported | 208.7 |
| Parquet | 9.8 | 8.2 | 85.6 |
| ORC | 759.6 | 46.7 | 90.8 |
| Avro | 1,411.1 | 5,259.7 | 774.1 |
| Vortex | 5.2 | not supported | not supported |
| Lance | 23.4 | not supported | not supported |
| Arrow IPC / Feather | 96.5 | 349.0 | not supported |
| *Postgres* | **0.21** |  |  |

## Not supported

- ClickHouse · delta: this chDB build has no deltaLake table function
- ClickHouse · lance: ClickHouse has no Lance input format
- ClickHouse · vortex: ClickHouse has no Vortex input format
- Spark · arrow: Spark has no Arrow IPC file reader
- Spark · lance: needs the lance-spark connector (not installed)
- Spark · vortex: Spark has no Vortex reader
