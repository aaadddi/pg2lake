-- Give Postgres the indexes a real app database would have, so comparisons are fair.
-- Run with:  docker exec -i pg psql -U postgres < sql/03_postgres_indexes.sql
CREATE INDEX IF NOT EXISTS lineitem_orderkey_idx ON lineitem (l_orderkey);
CREATE UNIQUE INDEX IF NOT EXISTS orders_pkey_idx ON orders (o_orderkey);
CREATE INDEX IF NOT EXISTS orders_custkey_idx ON orders (o_custkey);
CREATE UNIQUE INDEX IF NOT EXISTS customer_pkey_idx ON customer (c_custkey);
ANALYZE lineitem;
ANALYZE orders;
ANALYZE customer;
