"""Making copies of source tables, and finding them again.

  export.py        source table -> files, through DuckDB
  formats.py       the file format, Parquet: how to write and read it
  destination.py   the folder or bucket a copy is written to
  tableformats.py  registers a Parquet copy as an Iceberg or Delta table
  catalog.py       the record of every copy (warehouse/pg2lake.db)
  lakehouse.py     the Iceberg catalog, and one DuckDB connection over every copy
  details.py       one table's copies: path, preview and download
  dropped.py       deletes the copies in formats that earlier versions had
  disk_use.py      size and number of files per format, next to the source
"""
