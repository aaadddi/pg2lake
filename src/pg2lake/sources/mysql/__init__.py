"""MySQL and MariaDB. No replication yet: only its first part, reading values from the binlog.

  source.py  connecting, and what tables there are: the contract in sources/__init__.py
  query.py   a user's query on the server, and the same query in DuckDB's SQL
  row_values.py    the rows in a binlog event, as the values of the first copy; what types can't be replicated
  json_binary.py   MySQL's binary JSON as text
"""
