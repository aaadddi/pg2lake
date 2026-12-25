-- The Postgres password comes from the PGPASSWORD environment variable.
ATTACH 'host=localhost user=postgres dbname=postgres' AS pg (TYPE postgres);
SELECT * FROM pg.public.lineitem LIMIT 100;