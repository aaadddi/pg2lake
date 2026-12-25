-- The Postgres password comes from the PGPASSWORD environment variable.
INSTALL tpch; LOAD tpch;
INSTALL postgres; LOAD postgres;

CALL dbgen(sf = 1);   -- ~6M rows in lineitem; later try sf = 5 or 10

ATTACH 'host=localhost user=postgres dbname=postgres' AS pg (TYPE postgres);

CREATE TABLE pg.public.lineitem AS SELECT * FROM lineitem;
CREATE TABLE pg.public.orders   AS SELECT * FROM orders;
CREATE TABLE pg.public.customer AS SELECT * FROM customer;