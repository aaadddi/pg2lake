"""Which database to read, and the settings around it.

  config.py       Settings: the source database and the folders, from options, environment and settings file
  config_file.py  reads and creates pg2lake.toml (template: pg2lake.example.toml)
  connections.py  the interface's saved list of connections, without passwords
  duck.py         opens the DuckDB connections everything else uses
"""
