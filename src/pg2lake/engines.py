"""Query engines over the converted copies.

Each engine exposes every copy it can read as `<target>.<table>`, where a target is a file
format (parquet, orc, ...) or a table format (iceberg, delta), so the same unqualified SQL
runs against any target after switching the default schema/database.

  duckdb      embedded DuckDB (lakehouse.connect_all): every file format and table format
  clickhouse  embedded ClickHouse (chDB): Parquet, ORC, Avro, Arrow IPC, Iceberg.
              No Lance or Vortex reader, and the chDB build has no Delta table function.

A target an engine can't read is reported by `unsupported()` with the reason, so the
comparison can show "not supported" instead of silently leaving it out.
"""

import contextlib
import os
import tempfile
import threading
import time
from pathlib import Path

from . import catalog
from .compare import MAX_ROWS, RunResult, check_sql, run_lakehouse
from .config import Settings
from .export import PART_COL
from .formats import FORMATS, parquet_files

ENGINE_LABELS = {"duckdb": "DuckDB", "clickhouse": "ClickHouse"}


class Engine:
    name = ""

    def __init__(self, settings: Settings):
        self.settings = settings
        self.targets: dict[str, list[str]] = {}
        self.unsupported: dict[str, str] = {}     # target -> reason
        self.problems: dict[str, str] = {}        # "<target>.<table>" -> why it was left out
        self.lock = threading.Lock()              # one query at a time per engine connection

    @property
    def label(self) -> str:
        return ENGINE_LABELS[self.name]

    def run(self, sql: str, target: str, runs: int = 3, warmup: bool = False, engine_label: str = "") -> RunResult:
        raise NotImplementedError


class DuckDBEngine(Engine):
    name = "duckdb"

    def __init__(self, settings: Settings):
        super().__init__(settings)
        from .lakehouse import connect_all

        self.con, self.targets = connect_all(settings, self.problems)

    def run(self, sql, target, runs=3, warmup=False, engine_label=""):
        with self.lock:
            return run_lakehouse(self.con, sql, runs=runs, target=target, engine=engine_label, warmup=warmup)


# File formats ClickHouse reads with file(); Lance and Vortex have no ClickHouse input format.
CLICKHOUSE_FORMATS = {"parquet": "Parquet", "orc": "ORC", "avro": "Avro", "arrow": "Arrow"}
CLICKHOUSE_UNSUPPORTED = {
    "lance": "ClickHouse has no Lance input format",
    "vortex": "ClickHouse has no Vortex input format",
    "delta": "this chDB build has no deltaLake table function",
}


@contextlib.contextmanager
def _fs_root():
    """chDB only lets icebergLocal() read paths inside the process's *current* directory, checked
    at query time, and ignores user_files_path. pg2lake's paths are absolute, so run ClickHouse
    calls from "/". Callers hold the engine lock; settings don't depend on the cwd (config._START_DIR).
    """
    before = os.getcwd()
    os.chdir("/")
    try:
        yield
    finally:
        os.chdir(before)


def _ch_str(s: str) -> str:
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"


# chDB runs one embedded server per process, bound to the path of the first session, so every
# ClickHouseEngine shares this session (and its lock) and rebuilds the views on it.
_CH_SESSION = None
_CH_LOCK = threading.Lock()


def _ch_session():
    global _CH_SESSION
    if _CH_SESSION is None:
        from chdb import session

        _CH_SESSION = session.Session(tempfile.mkdtemp(prefix="pg2lake-chdb-"))
    return _CH_SESSION


class ClickHouseEngine(Engine):
    name = "clickhouse"

    def __init__(self, settings: Settings):
        super().__init__(settings)
        self.lock = _CH_LOCK
        self.session = _ch_session()
        self.unsupported = dict(CLICKHOUSE_UNSUPPORTED)
        with self.lock, _fs_root():
            self.session.query("USE default")
            for target in ["iceberg", "delta", *FORMATS]:   # views from an earlier engine on this session
                self.session.query(f"DROP DATABASE IF EXISTS `{target}`")

        for c in catalog.current(settings.warehouse):
            if c.format not in CLICKHOUSE_FORMATS:
                continue
            root = Path(c.location)
            if c.format == "parquet":
                # Only the data files: skip _delta_log/ (its checkpoints are Parquet) by matching
                # the layout pg2lake writes, and don't turn hive folders into a column.
                partitioned = any(Path(f).parent != root for f in parquet_files(root))
                pattern = f"{root}/{PART_COL}=*/*.parquet" if partitioned else f"{root}/*.parquet"
            else:
                pattern = f"{root}/*{FORMATS[c.format].extension}"
            self._view(c.format, c.source_table,
                       f"SELECT * FROM file({_ch_str(pattern)}, {CLICKHOUSE_FORMATS[c.format]}) "
                       "SETTINGS use_hive_partitioning = 0")

        from . import lakehouse, tableformats

        for name in lakehouse.list_tables(settings):
            st = tableformats.status(settings, name, "iceberg")
            if not st.ok:
                self.problems[f"iceberg.{name}"] = st.detail
                continue
            tbl = lakehouse.get_catalog(settings).load_table((settings.namespace, name))
            table_dir = Path(tbl.metadata_location.removeprefix("file://")).parent.parent
            # Pin the snapshot: if ClickHouse ever picked another metadata.json in the folder,
            # the query fails instead of reading a different table version.
            snap = tbl.current_snapshot().snapshot_id
            self._view("iceberg", name, f"SELECT * FROM icebergLocal({_ch_str(str(table_dir))}) "
                                        f"SETTINGS iceberg_snapshot_id = {snap}")

    def _view(self, target: str, table: str, select: str) -> None:
        with self.lock, _fs_root():
            self.session.query(f"CREATE DATABASE IF NOT EXISTS `{target}`")
            self.session.query(f"CREATE OR REPLACE VIEW `{target}`.`{table}` AS {select}")
        self.targets.setdefault(target, []).append(table)

    def run(self, sql, target, runs=3, warmup=False, engine_label=""):
        import pyarrow as pa

        res = RunResult(engine=engine_label or f"ClickHouse · {target}")
        try:
            sql = check_sql(sql)
            # Cap the rows like the other engines' fetchmany(MAX_ROWS + 1).
            capped = f"SELECT * FROM ({sql}) LIMIT {MAX_ROWS + 1}"
            with self.lock, _fs_root():
                self.session.query(f"USE `{target}`")
                for i in range(runs + warmup):
                    start = time.perf_counter()
                    out = self.session.query(capped, "ArrowStream")
                    elapsed = time.perf_counter() - start
                    if warmup and i == 0:
                        res.cold = elapsed
                    else:
                        res.times.append(elapsed)
            table = pa.ipc.open_stream(out.bytes()).read_all() if out.bytes() else pa.table({})
            res.columns = table.column_names
            rows = [tuple(r.values()) for r in table.to_pylist()]
            res.truncated = len(rows) > MAX_ROWS
            res.rows = rows[:MAX_ROWS]
        except Exception as e:
            res.error = f"{type(e).__name__}: {str(e).strip().splitlines()[0]}"
        return res

    def close(self):
        """Nothing to release: the chDB session is shared for the life of the process."""


ENGINES = {"duckdb": DuckDBEngine, "clickhouse": ClickHouseEngine}


def available() -> list[str]:
    out = ["duckdb"]
    try:
        import chdb  # noqa: F401

        out.append("clickhouse")
    except ImportError:
        pass
    return out


def open_engines(settings: Settings, names: list[str] | None = None) -> dict[str, Engine]:
    return {n: ENGINES[n](settings) for n in (names or available())}
