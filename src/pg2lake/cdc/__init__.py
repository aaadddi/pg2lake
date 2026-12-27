"""Change data capture: one full copy of each table, then every later change from the source's log.

  main.py       CDC: check, init (first snapshot), run_once / snapshot / start / stop, configure, status, drop
  postgres.py   the Postgres connector: checks, publication, replication slot, reading the WAL
  pgoutput.py   decodes Postgres's logical replication messages
  batch.py      folds a stream of changes into the final state of each primary key
  iceberg.py    creates the Iceberg table from the snapshot and applies a batch to it
  destination.py the folder the tables are written to: checks, and the paths in it
  move.py       moves the tables to another folder while replication goes on
  move_record.py how far a move is, for the interface and for repairs after a crash
  values.py     values as text, for the staging tables and the change log
  moment.py     brings a copy to the source's present moment and holds both there, for `verify`
  versions.py   opens, keeps and releases past versions of a table
  history.py    records of snapshots and change-log files
  change_log.py every change with its old and new values, time, position and original message
  recorder.py   writes the records during a capture, and repairs them after a crash
  replications.py lists every replication of a connection, and how each is doing
  background.py starts and stops the scheduled run, and starts moves, as processes of their own
  state.py      the saved plan and position (warehouse/pg2lake.db), and the one-writer lock

All of them work on one replication, except replications.py. See connection/workspaces.py.

Design and limits: docs/cdc.md.
"""

from .main import CDC, CDCError, NotReady

__all__ = ["CDC", "CDCError", "NotReady"]
