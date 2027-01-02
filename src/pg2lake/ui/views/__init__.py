"""The interface's pages.

  home.py               the connections, and making a new one
  overview.py           one connection at a glance, and where to go
  tables.py             every table; one with its columns, rows and copies
  table_query.py        the query part of a table's page
  convert.py            the copies per format, and registering them as Iceberg or Delta
  convert_form.py       the form that makes new copies
  verify.py             whether each copy is identical, and earlier checks
  replication.py        the state of replication and its schedule
  replication_setup.py  the steps that set it up
  history.py            what changed in the source, newest first
  snapshots.py          every capture, and its data
  changes.py            a summary of the changes
  change_list.py        the list of single changes
  change_details.py     one change, with the log entry that proves it
  storage.py            disk use and number of files per format
  maintenance.py        a table's health, and the fixes for it
  query.py              the same SQL on the source and on every copy
  benchmark.py          every example query on every engine and format

Not named pages/: Streamlit treats a folder of that name next to app.py as pages of its own.
"""
