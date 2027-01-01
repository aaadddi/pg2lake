"""Postgres. Only the files of sources/ itself use these; the rest of pg2lake goes through sources and sources/logs.py.

  source.py       connecting, and what tables there are: the contract in sources/__init__.py
  log.py          the write-ahead log for replication: the contract in sources/logs.py
  checks.py       what replication needs, and the SQL with which an administrator adds what is missing
  replication.py  the SQL behind log.py: tables, publication, replication slot, reading the WAL
  pgoutput.py     decodes Postgres's logical replication messages
"""
