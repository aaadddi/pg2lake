"""Query engines over the converted copies.

Each engine exposes every copy it can read as `<target>.<table>`, where a target is a file
format (parquet, orc, ...) or a table format (iceberg, delta, or iceberg@<name> for the tables of
another replication than the main one), so the same unqualified SQL
runs against any target after switching the default schema/database.

  duckdb      embedded DuckDB (lakehouse.connect_all): every file format and table format
  clickhouse  embedded ClickHouse (chDB): Parquet, ORC, Avro, Arrow IPC, Iceberg.
              No Lance or Vortex reader, and the chDB build has no Delta table function.
  spark       Spark 4.1 in Docker (docker-compose.yml), over Spark Connect: Parquet, ORC, Avro,
              Iceberg, Delta. No Arrow IPC, Lance or Vortex reader.

A target an engine can't read is reported by `unsupported()` with the reason, so the
comparison can show "not supported" instead of silently leaving it out.
"""

import contextlib
import json
import os
import tempfile
import threading
import time
from pathlib import Path

from ..connection import workspaces
from ..connection.config import LOCAL_SPARK, Settings, spark_url
from ..copies import catalog
from ..copies.export import PART_COL
from ..copies.formats import FORMATS, avro_renames, parquet_files
from ..storage import s3
from ..storage.s3_copies import ONLY_DUCKDB
from .compare import MAX_ROWS, RunResult, check_sql, run_lakehouse

ENGINE_LABELS = {"duckdb": "DuckDB", "clickhouse": "ClickHouse", "spark": "Spark"}


class Engine:
    """Base class of a query engine over the converted copies.

    A subclass sets up, in __init__, something that makes plain table names (`lineitem`) resolve
    to one target's copy, and fills:
      targets      {target: [tables]} it can query, e.g. {"parquet": ["lineitem", "orders"]}
      unsupported  {target: reason} for formats it can't read at all
      problems     {"<target>.<table>": reason} for copies left out (broken or stale tables)
    run() then executes SQL against one target. Engines are not thread-safe: run() holds `lock`.
    """
    name = ""

    def __init__(self, settings: Settings):
        self.settings = settings
        self.targets: dict[str, list[str]] = {}
        self.unsupported: dict[str, str] = {}     # target -> reason
        self.problems: dict[str, str] = {}        # "<target>.<table>" -> why it was left out
        self.skipped: dict[str, str] = {}         # "<target>.<table>" -> why this engine can't read a good copy
        self.in_s3: frozenset = frozenset()       # (target, table) of the copies in S3, opened or not
        self.lock = threading.Lock()              # one query at a time per engine connection

    @property
    def label(self) -> str:
        """Display name of the engine ("DuckDB", "ClickHouse", "Spark")."""
        return ENGINE_LABELS[self.name]

    def _iceberg_here(self):
        """(target, table, PyIceberg table) of the usable Iceberg tables on this computer. The others get their reason in
        `problems`, and those in S3 in `skipped`: only DuckDB reads them."""
        from ..copies import lakehouse, tableformats

        for target, table, place in lakehouse.every_version(self.settings):
            if catalog.is_s3(place):
                self.skipped[f"{target}.{table}"] = ONLY_DUCKDB
                continue
            workspace = workspaces.of_target(self.settings, target)
            st = tableformats.status(workspace, table, "iceberg")
            if not st.ok:
                self.problems[f"{target}.{table}"] = st.detail
                continue
            yield target, table, lakehouse.get_catalog(workspace).load_table((workspace.namespace, table))

    def run(self, sql: str, target: str, runs: int = 3, warmup: bool = False, engine_label: str = "") -> RunResult:
        """Run `sql` against `target`: an optional warm-up, then `runs` timed runs, in a RunResult.

        Never raises for a bad query: the error goes in RunResult.error.
        """
        raise NotImplementedError

    def show_version(self, target: str, table: str, metadata_location: str, version: int | None) -> None:
        """Read this version of a replicated Iceberg table from now on."""
        raise NotImplementedError

    def close(self) -> None:
        """Release what the engine holds open. Nothing by default."""


def _tables_in(tree):
    """(schema or "", table) of every table named in a query, as json_serialize_sql gives it."""
    if isinstance(tree, dict):
        if tree.get("type") == "BASE_TABLE":
            yield tree.get("schema_name", ""), tree["table_name"]
        tree = list(tree.values())
    if isinstance(tree, list):
        for part in tree:
            yield from _tables_in(part)


class DuckDBEngine(Engine):
    """Embedded DuckDB, reading every target: one schema per target (lakehouse.connect_all),
    selected per query with SET search_path.

    A copy in S3 is listed from the start, but S3 is only asked once a query or a page needs that copy.
    """
    name = "duckdb"

    def __init__(self, settings: Settings):
        super().__init__(settings)
        self._connect()

    def _connect(self) -> None:
        """Open every copy on this computer."""
        from ..copies.lakehouse import connect_all

        self.s3_login = None                      # the login the copies in S3 were opened with
        self.waiting: set = set()                 # those of in_s3 that aren't open yet
        self.problems.clear()
        self.con, self.targets = connect_all(self.settings, self.problems, waiting=self.waiting)
        self.in_s3 = frozenset(self.waiting)

    def _use_s3(self) -> None:
        """Before S3 is used: start over if the login was replaced since. Some last only 15 minutes."""
        login = s3.login_name()
        if self.s3_login not in (None, login):
            self.con.close()
            self._connect()
        self.s3_login = login

    def open_copies(self, copies) -> None:
        """Make sure these (target, table) copies can be read. Only those in S3 need anything. ValueError if one can't be
        opened; it is tried again the next time. Hold `lock`, and keep it while reading them."""
        from ..copies.lakehouse import open_copy

        copies = set(copies) & self.in_s3
        if not copies:
            return
        self._use_s3()
        for target, table in sorted(copies & self.waiting):
            why = {}
            try:
                opened = open_copy(self.con, self.settings, target, table, why)
            except Exception as e:
                opened, why = False, {"": s3.explain(e) or f"{type(e).__name__}: {str(e).splitlines()[0]}"}
            if not opened:
                raise ValueError(f"The copy of {table} in S3 can't be opened. {next(iter(why.values()))}")
            self.waiting.discard((target, table))

    def _in_s3_for(self, sql: str, target: str) -> set:
        """The copies in S3 a query on `target` reads. Empty if it can't be parsed: running it then gives the error."""
        if not self.in_s3:
            return set()
        # Parsed only. con.get_table_names() also binds, and refuses JOIN ... USING on tables it can't see yet.
        tree = json.loads(self.con.execute("SELECT json_serialize_sql(?)", [sql]).fetchall()[0][0])
        read = {(schema.lower() or target, table.lower()) for schema, table in _tables_in(tree)}
        return {(t, name) for t, name in self.in_s3 if (t, name.lower()) in read}

    def show_version(self, target, table, metadata_location, version):
        """Point the table's view at the version's metadata file."""
        from ..copies.lakehouse import iceberg_view

        with self.lock:
            if (target, table) in self.in_s3:
                self._use_s3()
            iceberg_view(self.con, target, table, metadata_location)
            self.waiting.discard((target, table))

    def close(self):
        """Close the DuckDB connection."""
        self.con.close()

    def run(self, sql, target, runs=3, warmup=False, engine_label=""):
        """Run through compare.run_lakehouse with the search_path set to `target`."""
        with self.lock:
            try:
                self.open_copies(self._in_s3_for(sql, target))
            except ValueError as e:
                return RunResult(engine=engine_label or f"DuckDB · {target}", error=str(e))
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
    """A ClickHouse string literal (backslashes and single quotes escaped)."""
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _ch_name(name: str) -> str:
    """A ClickHouse identifier (backslashes and backquotes escaped)."""
    return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`"


# chDB runs one embedded server per process, bound to the path of the first session, so every
# ClickHouseEngine shares this session (and its lock) and rebuilds the views on it.
_CH_LOCK = threading.Lock()


def _ch_session():
    """The process-wide chDB session, created on first use in a throwaway temp folder.

    Kept on the chdb module, not here: Streamlit reloads pg2lake's modules when their source changes,
    and a reloaded module would forget the session and fail to start a second server."""
    import chdb
    from chdb import session

    if getattr(chdb, "_pg2lake_session", None) is None:
        chdb._pg2lake_session = session.Session(tempfile.mkdtemp(prefix="pg2lake-chdb-"))
    return chdb._pg2lake_session


class ClickHouseEngine(Engine):
    """Embedded ClickHouse (chDB): one database per target, with a view per table.

    Views read the files directly: file(glob, Format) for Parquet/ORC/Avro/Arrow IPC and
    icebergLocal(table folder) for Iceberg. A query runs after `USE <target>`.
    """
    name = "clickhouse"

    def __init__(self, settings: Settings):
        super().__init__(settings)
        self.lock = _CH_LOCK
        self.session = _ch_session()
        self.unsupported = dict(CLICKHOUSE_UNSUPPORTED)
        with self.lock, _fs_root():
            self.session.query("USE default")
            self.session.query("SET session_timezone = 'UTC'")
            old = self.session.query("SELECT name FROM system.databases WHERE startsWith(name, 'iceberg@')", "TabSeparated")
            others = str(old.bytes(), "utf-8").split() if old.bytes() else []
            for target in ["iceberg", *others, "delta", *FORMATS]:   # views from an earlier engine on this session
                self.session.query(f"DROP DATABASE IF EXISTS `{target}`")

        for c in catalog.current(settings.warehouse):
            if c.format not in CLICKHOUSE_FORMATS:
                continue
            if catalog.is_s3(c.location):
                self.skipped[f"{c.format}.{c.source_table}"] = ONLY_DUCKDB
                continue
            root = Path(c.location)
            if c.format == "parquet":
                # Only the data files: skip _delta_log/ (its checkpoints are Parquet) by matching
                # the layout pg2lake writes, and don't turn hive folders into a column.
                partitioned = any(Path(f).parent != root for f in parquet_files(root))
                pattern = f"{root}/{PART_COL}=*/*.parquet" if partitioned else f"{root}/*.parquet"
            else:
                pattern = f"{root}/*{FORMATS[c.format].extension}"
            columns = "*"
            if c.format == "avro" and (renames := avro_renames(root)):
                columns = ", ".join(f"{_ch_name(a)} AS {_ch_name(b)}" for a, b in renames)
            self._view(c.format, c.source_table,
                       f"SELECT {columns} FROM file({_ch_str(pattern)}, {CLICKHOUSE_FORMATS[c.format]}) "
                       "SETTINGS use_hive_partitioning = 0")

        for target, name, tbl in self._iceberg_here():
            self._iceberg_view(target, name, tbl.metadata_location, tbl.current_snapshot().snapshot_id)

    def _iceberg_view(self, target: str, table: str, metadata_location: str, version: int | None) -> None:
        """A view of one version of an Iceberg table. The version is pinned: if ClickHouse ever picked another metadata.json
        in the folder, the query fails instead of reading a different one."""
        table_dir = Path(metadata_location.removeprefix("file://")).parent.parent
        self._view(target, table, f"SELECT * FROM icebergLocal({_ch_str(str(table_dir))}) "
                                     f"SETTINGS iceberg_snapshot_id = {version}")

    def show_version(self, target, table, metadata_location, version):
        """Replace the table's view."""
        self._iceberg_view(target, table, metadata_location, version)
        if why := self.problems.pop(f"{target}.{table}", None):
            raise RuntimeError(why)

    def _view(self, target: str, table: str, select: str) -> None:
        """Create (or replace) the view `<target>.<table>` and record the table as queryable."""
        try:
            with self.lock, _fs_root():
                self.session.query(f"CREATE DATABASE IF NOT EXISTS `{target}`")
                self.session.query(f"CREATE OR REPLACE VIEW `{target}`.`{table}` AS {select}")
        except Exception as e:   # one unreadable copy must not hide the others
            self.problems[f"{target}.{table}"] = f"{type(e).__name__}: {str(e).strip().splitlines()[0]}"
            return
        if table not in self.targets.setdefault(target, []):
            self.targets[target].append(table)

    def run(self, sql, target, runs=3, warmup=False, engine_label=""):
        """Run `sql` on `target`'s database and read the result as an Arrow stream.

        The query is wrapped in `SELECT * FROM (...) LIMIT MAX_ROWS + 1`, so a huge result is cut
        short inside ClickHouse, as the other engines do with fetchmany.
        """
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


SPARK_UNSUPPORTED = {
    "arrow": "Spark has no Arrow IPC file reader",
    "lance": "needs the lance-spark connector (not installed)",
    "vortex": "Spark has no Vortex reader",
}


def spark_mounts(container: str = "pg2lake-spark") -> list[str] | None:
    """Host folders the Spark container sees at the same path (bind mounts), or None if unknown
    (no docker CLI, or a Spark server that isn't this compose container)."""
    import json
    import subprocess

    try:
        out = subprocess.run(["docker", "inspect", container, "--format", "{{json .Mounts}}"],
                             capture_output=True, text=True, timeout=5)
        if out.returncode != 0:
            return None
        # Docker Desktop sometimes reports the host path as seen from its VM: /host_mnt/Users/...
        return [m["Destination"] for m in json.loads(out.stdout) if m.get("Type") == "bind"
                and m.get("Source", "").removeprefix("/host_mnt") == m.get("Destination")]
    except Exception:
        return None


def spark_reachable(url: str | None = None, timeout: float = 0.5) -> bool:
    """Whether something answers on the Spark Connect port (a TCP connect, no Spark session)."""
    import socket
    from urllib.parse import urlparse

    u = urlparse((url or spark_url()).replace("sc://", "http://", 1))
    try:
        with socket.create_connection((u.hostname or "localhost", u.port or 15002), timeout=timeout):
            return True
    except OSError:
        return False


class SparkEngine(Engine):
    """Spark in Docker over Spark Connect (no Java on the host).

    The container sees out/ and warehouse/ at the same absolute paths (docker-compose.yml).
    Spark has no per-target databases for path-based tables here, so each target's tables are
    registered as temp views with the plain table names when a query switches target (outside the
    timed runs), which makes the same unqualified SQL work as on the other engines.
    """

    name = "spark"
    _lock = threading.Lock()   # getOrCreate() hands every SparkEngine the same session

    def __init__(self, settings: Settings):
        super().__init__(settings)
        self.lock = SparkEngine._lock
        from pyspark.sql import SparkSession

        url = spark_url()
        self.spark = SparkSession.builder.remote(url).getOrCreate()
        # Postgres semantics for "quoted" identifiers (verify_sql and user SQL quote that way).
        self.spark.conf.set("spark.sql.ansi.doubleQuotedIdentifiers", "true")
        self.spark.conf.set("spark.sql.session.timeZone", "UTC")
        self.unsupported = dict(SPARK_UNSUPPORTED)
        self._mounts = spark_mounts() if url == LOCAL_SPARK else None
        self._sources: dict[str, dict[str, callable]] = {}
        self._active: str | None = None
        read = self.spark.read

        def load_avro(folder: str):
            """The Avro files, with the columns' real names (formats.avro_renames)."""
            df, renames = read.format("avro").load(folder), avro_renames(Path(folder))
            return df.toDF(*(real for _, real in renames)) if renames else df

        for c in catalog.current(settings.warehouse):
            loader = {"parquet": read.parquet, "orc": read.orc,
                      "avro": load_avro}.get(c.format)
            if loader and catalog.is_s3(c.location):
                self.skipped[f"{c.format}.{c.source_table}"] = ONLY_DUCKDB
            elif loader:
                self._add(c.format, c.source_table, lambda p=c.location, f=loader: f(p), c.location)

        from ..copies import tableformats

        for target, name, tbl in self._iceberg_here():
            self._add(target, name, lambda m=tbl.metadata_location: read.format("iceberg").load(m), tbl.metadata_location)
        for c in catalog.current(settings.warehouse):
            if c.format != "parquet":
                continue
            st = tableformats.status(settings, c.source_table, "delta")
            if st.state == "not registered":
                continue
            if not st.ok:
                self.problems[f"delta.{c.source_table}"] = st.detail
                continue
            self._add("delta", c.source_table, lambda p=c.location: read.format("delta").load(p), c.location)

    def _add(self, target, table, load, path: str = ""):
        """Remember how to load `table` for `target` (a callable returning a DataFrame).

        A copy outside the container's mounts would fail at query time, so it is left out
        with the reason instead (only checked when the mounts are known).
        """
        path = path.removeprefix("file://")
        if path and self._mounts is not None and not any(
                path == m or path.startswith(m.rstrip("/") + "/") for m in self._mounts):
            self.problems[f"{target}.{table}"] = (f"{path} is not visible to the Spark container "
                                                 f"(it mounts {', '.join(self._mounts) or 'nothing'})")
            return
        try:
            load().columns   # resolves the schema now: one unreadable copy must not stop the target's others
        except Exception as e:
            why = str(e).strip().splitlines()[0]
            if target == "orc" and "at or near 'with'" in why:
                why = "Spark's ORC reader has no time-zone timestamps (a timestamptz column)"
            self.problems[f"{target}.{table}"] = why
            return
        self._sources.setdefault(target, {})[table] = load
        self.targets.setdefault(target, []).append(table)

    def show_version(self, target, table, metadata_location, version):
        """Load the version's metadata file the next time the table is used."""
        with self.lock:
            self._sources[target][table] = lambda: self.spark.read.format("iceberg").load(metadata_location)
            self._active = None

    def _use(self, target: str) -> None:
        """Point the plain table names at `target`'s copies."""
        if self._active == target:
            return
        for t in {t for ts in self._sources.values() for t in ts} - set(self._sources[target]):
            self.spark.catalog.dropTempView(t)
        for table, load in self._sources[target].items():
            df = load()
            if PART_COL in df.columns:       # hive folders (Parquet) / Delta partition column
                df = df.drop(PART_COL)
            df.createOrReplaceTempView(f"`{table}`")   # backquoted: names may contain spaces
        self._active = target

    def run(self, sql, target, runs=3, warmup=False, engine_label=""):
        """Run `sql` on `target` through Spark Connect, fetching the result as Arrow.

        Times include the round trip to the container and Spark's planning, as a client would see.
        After an error, the views are rebuilt on the next call.
        """
        res = RunResult(engine=engine_label or f"Spark · {target}")
        try:
            sql = check_sql(sql)
            capped = f"SELECT * FROM ({sql}) AS pg2lake_q LIMIT {MAX_ROWS + 1}"
            with self.lock:
                self._use(target)
                for i in range(runs + warmup):
                    start = time.perf_counter()
                    table = self.spark.sql(capped).toArrow()
                    elapsed = time.perf_counter() - start
                    if warmup and i == 0:
                        res.cold = elapsed
                    else:
                        res.times.append(elapsed)
            res.columns = table.column_names
            rows = [tuple(r.values()) for r in table.to_pylist()]
            res.truncated = len(rows) > MAX_ROWS
            res.rows = rows[:MAX_ROWS]
        except Exception as e:
            self._active = None   # rebuild the views next time
            res.error = f"{type(e).__name__}: {str(e).strip().splitlines()[0]}"
        return res


ENGINES = {"duckdb": DuckDBEngine, "clickhouse": ClickHouseEngine, "spark": SparkEngine}


def available() -> list[str]:
    """Engines that can run now: DuckDB always, ClickHouse if chdb is installed, Spark if its server answers."""
    out = ["duckdb"]
    try:
        import chdb  # noqa: F401

        out.append("clickhouse")
    except ImportError:
        pass
    try:
        import pyspark.sql.connect  # noqa: F401

        if spark_reachable():
            out.append("spark")
    except ImportError:
        pass
    return out


def pick(engines: str | list[str] | None) -> list[str]:
    """"all", "duckdb,spark" or a list -> engine names that can run now; says what is missing."""
    ready = available()
    if not engines or engines == "all":
        return ready
    names = [n.strip() for n in engines.split(",") if n.strip()] if isinstance(engines, str) else list(engines)
    bad = [n for n in names if n not in ENGINES]
    if bad:
        raise ValueError(f"Unknown engine(s) {', '.join(bad)}; choose from {', '.join(ENGINES)}")
    missing = [n for n in names if n not in ready]
    if missing:
        raise ValueError(f"Engine(s) not available: {', '.join(missing)} (clickhouse needs "
                         'pip install "pg2lake[clickhouse]"; spark needs "pg2lake[spark]" and a running '
                         "Spark Connect server)")
    return names


def open_engines(settings: Settings, names: list[str] | None = None) -> dict[str, Engine]:
    """Open the named engines (default: every available one), keyed by name."""
    return {n: ENGINES[n](settings) for n in (names or available())}
