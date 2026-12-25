-- The Postgres password comes from the PGPASSWORD environment variable.
INSTALL postgres; LOAD postgres;
ATTACH 'host=localhost user=postgres dbname=postgres' AS pg (TYPE postgres, READ_ONLY);

-- peek at the data without copying it
SELECT * FROM pg.public.lineitem LIMIT 5;

-- export to Parquet
COPY (SELECT * FROM pg.public.lineitem)
TO 'out/lineitem.parquet' (FORMAT parquet, COMPRESSION zstd);