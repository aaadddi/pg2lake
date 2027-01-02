"""The `pg2lake` command.

  main.py         puts the commands together, runs one, and turns errors into one line
  convert.py      convert, register, sync
  verify.py       verify, checks
  overview.py     catalog, storage, tables
  maintenance.py  maintenance
  query.py        query
  bench.py        bench
  cdc.py          cdc: its options
  cdc_actions.py  cdc: what each action does
  s3.py           s3: sign in to S3
  config.py       config
  ui.py           ui
  common.py       the running command's settings, and options several commands share

A new command goes in the file of its group: a cmd_* function, and its options in that file's add_commands().
"""
