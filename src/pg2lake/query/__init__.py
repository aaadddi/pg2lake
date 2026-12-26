"""Running the same SQL on the source and on every copy, and timing it.

  engines.py    DuckDB, ClickHouse (chDB) and Spark over the copies
  runner.py     one query on the source and on every (engine, copy) pair
  compare.py    runs and times a query, and decides whether two results are the same
  presets.py    example queries
  benchmark.py  every example query everywhere, plus storage, saved as one record
"""
