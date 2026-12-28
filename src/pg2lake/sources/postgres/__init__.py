"""Postgres. Only the files of sources/ itself use these; the rest of pg2lake goes through sources and sources/logs.py.

  source.py       connecting, and what tables there are: the contract in sources/__init__.py
  log.py          the write-ahead log for replication: the contract in sources/logs.py
  replication.py  the SQL behind log.py: checks, publication, replication slot, reading the WAL
  pgoutput.py     decodes Postgres's logical replication messages
"""
