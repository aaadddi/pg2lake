"""Making copies of source tables, and finding them again.

  export.py        source table -> files, through DuckDB
  formats.py       the six file formats: how to write and read each
  destination.py   the folder or bucket a copy is written to
  tableformats.py  registers a Parquet copy as an Iceberg or Delta table
  catalog.py       the record of every copy (warehouse/pg2lake.db)
  lakehouse.py     the Iceberg catalog, and one DuckDB connection over every copy
  details.py       one table's copies: path, preview and download
  disk_use.py      size and number of files per format, next to the source
"""
