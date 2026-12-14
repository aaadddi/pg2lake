import os
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog

warehouse = os.path.abspath("warehouse")
parquet_file = os.path.abspath("out/lineitem.parquet")

catalog = SqlCatalog(
    "local",
    uri=f"sqlite:///{warehouse}/catalog.db",
    warehouse=f"file://{warehouse}",
)
catalog.create_namespace_if_not_exists("tpch")

schema = pq.read_schema(parquet_file)
tbl = catalog.create_table_if_not_exists("tpch.lineitem", schema=schema)
tbl.add_files(file_paths=[f"file://{parquet_file}"])

files = tbl.inspect.files().select(["file_path", "record_count", "file_size_in_bytes"])
print(files.to_pylist())
print("Table metadata:", tbl.metadata_location)

