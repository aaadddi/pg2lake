ATTACH 'host=localhost user=postgres password=pg dbname=postgres' AS pg (TYPE postgres);
SELECT * FROM pg.public.lineitem LIMIT 100;