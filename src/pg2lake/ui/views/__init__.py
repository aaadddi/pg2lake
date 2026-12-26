"""The interface's pages.

  home.py               the connections, and making a new one
  tables.py             every table; one with its columns, rows and copies
  table_query.py        the query part of a table's page
  convert_form.py       the form that makes new copies
  verify.py             whether each copy is identical, and earlier checks
  replication.py        the state of replication and its schedule
  replication_setup.py  the steps that set it up
  history.py            what changed in the source, newest first
  snapshots.py          every capture, and its data
  changes.py            a summary of the changes
  change_list.py        the list of single changes
  change_details.py     one change, with the log entry that proves it

Not named pages/: Streamlit treats a folder of that name next to app.py as pages of its own.
"""
