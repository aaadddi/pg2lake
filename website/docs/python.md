title: Use it from Python
summary: The same features as a Python library, for scripts and notebooks.

## Connect

```python
import pg2lake

lake = pg2lake.connect("postgresql://me@localhost:5432/shop", password="...")
lake.tables()
```

`connect` stops with an error if the database can't be reached. It also takes `schema`, `home` (the folder for copies) and `kind="mysql"`.

## Copy and check

```python
lake.convert("orders", formats="parquet", sort_by="ordered_on")
lake.register("orders")

for result in lake.verify("orders"):
    print(result["target"], result["ok"], result["detail"])
```

`convert()` without a table name copies every table.

## Ask questions

`sql` asks one copy and gives you the rows, up to 10,000:

```python
lake.sql("SELECT status, count(*) AS orders FROM orders GROUP BY status")
```

`query` runs the question on Postgres and every copy, and gives you the timings:

```python
import pandas as pd

pd.DataFrame(lake.query("SELECT count(*) FROM orders", runs=5))
```

Results are lists of dictionaries, so they fit straight into a pandas DataFrame.

## Sizes and health

```python
pd.DataFrame(lake.storage("orders"))
lake.doctor("orders")
```

`doctor` needs an Iceberg table, which `register` creates. To repair a table, use [the command line or the interface](doctor.html#fix-it).

## Keep copies up to date

```python
cdc = lake.cdc()
cdc.check(["orders"])            # is Postgres ready? changes nothing
cdc.init(["orders"])             # set up and make the first copy
cdc.run_once()                   # apply everything new
cdc.snapshot("before import")    # keep this moment
cdc.drop()                       # stop, and tidy up in Postgres
```

`cdc.start()` repeats `run_once()` on the schedule until the program ends. Read [Keep copies up to date](keep-up-to-date.html) first: it explains what this adds to your database.

## All methods

| Method | What it does |
|---|---|
| `tables()`, `schemas()` | What is in the database |
| `convert(tables, formats, ...)` | Copy tables into files |
| `register(tables, table_formats)` | Make Iceberg and Delta tables |
| `verify(tables, engines)` | Compare copies with the original |
| `storage(table)` | Size and number of files |
| `sql(sql, target, engine)` | Ask one copy, get rows |
| `query(sql, engines, targets, runs)` | Ask every copy, get timings |
| `doctor(table)` | Health score and advice |
| `cdc()` | Automatic updates |
| `close()` | Free the memory the engines use. Your copies stay |
