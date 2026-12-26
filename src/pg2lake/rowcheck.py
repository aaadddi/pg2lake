"""Row-by-row comparison of a copy with its source, in DuckDB.

Totals per column (compare.verify_sql) can't see a value that moved to another row, or text replaced
by text of the same length. Here every whole row is hashed, and the hashes are added up:

  * the sum doesn't depend on row order, so nothing is sorted and memory use stays flat;
  * a row that is missing, extra, duplicated or changed in any column changes the sum.
    (Two different tables could only agree by a 64-bit hash coincidence.)

DuckDB reads both sides, so this works for every kind of source. It is also the reader that made the
copy, so the totals, which Postgres computes itself, stay as an independent second check.
The source is compared after the documented type conversions (export.portable_columns).
A replicated table is read at one moment on both sides (cdc/moment.py).
"""

from . import sources
from .config import Settings, redact
from .export import _quote, portable_columns, source_query
from .lakehouse import connect_all

MATCHED, DIFFERENT, FAILED, WAITING = "matched", "different", "failed", "waiting"   # what a check can end with

_INTEGERS = {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT",
             "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT"}


def row_hash(columns: list[str]) -> str:
    """SQL for one row's 64-bit hash. The outer hash mixes the combined value once more, so that
    adding up many rows' hashes can't cancel out differences in a single column."""
    return f"hash(hash({', '.join(columns)}))"


def digest(columns: list[str]) -> str:
    """SQL aggregate: the order-independent fingerprint of all rows."""
    return f"SUM({row_hash(columns)}::HUGEINT)"


def _family(duck_type: str) -> str:
    """Types that hold the same values under another name in some formats (formats.TYPE_CHANGES,
    Iceberg's missing smallint, JSON kept as text). Any other type difference is a failure."""
    if duck_type in _INTEGERS:
        return "integer"
    if duck_type.startswith("TIMESTAMP"):
        return "timestamp"
    return "VARCHAR" if duck_type == "JSON" else duck_type


def fingerprint_type(duck_type: str) -> str:
    """A DuckDB type as the Postgres type name compare.verify_sql picks its totals by."""
    fam = _family(duck_type)
    if fam.startswith("DECIMAL"):
        return "numeric"
    return {"integer": "bigint", "timestamp": "timestamp without time zone", "VARCHAR": "text", "DATE": "date",
            "BOOLEAN": "boolean", "DOUBLE": "double precision", "FLOAT": "real"}.get(fam, duck_type)


class RowCheck:
    """One source table, hashed once, to check any number of copies against. A context manager.

    It opens its own DuckDB connection with only this table's copies, so it never touches the
    connections the query engines (or another UI session) are using.
    """

    def __init__(self, settings: Settings, table: str, moment=None):
        """`moment` (cdc.moment.Moment) fixes both sides of a replicated table; without it, the present data is read."""
        self.settings, self.table, self.moment = moment.settings if moment else settings, table, moment
        self.problems: dict[str, str] = {}
        self.con, self.targets = connect_all(settings, self.problems, only=table, pinned=moment and moment.metadata)
        try:
            sources.attach(self.con, self.settings)
            self._adopt_snapshot()
            src = f"src.{_quote(settings.schema)}.{_quote(table)}"
            convert, _ = portable_columns(self.con, src, dict(sources.columns(settings, table)))
            self.source = f"({source_query(src, None, 'month', None, convert)})"
            self.columns = self._describe(self.source)
            self.rows, self.digest = self._digest(self.source, [_quote(c) for c, _ in self.columns])
        except BaseException:
            self.con.close()
            raise

    def __enter__(self) -> "RowCheck":
        return self

    def __exit__(self, *_) -> None:
        self.con.close()

    def _describe(self, relation: str) -> list[tuple[str, str]]:
        return [(r[0], r[1]) for r in self.con.execute(f"DESCRIBE SELECT * FROM {relation}").fetchall()]

    def _digest(self, relation: str, exprs: list[str]) -> tuple[int, int | None]:
        return self.con.execute(f"SELECT COUNT(*), {digest(exprs)} FROM {relation}").fetchall()[0]

    def _adopt_snapshot(self) -> None:
        """Read the source as it was at the moment, for as long as this transaction lasts. It must be the first query."""
        if self.moment:
            self.con.execute("BEGIN")
            adopt = f"SET TRANSACTION SNAPSHOT '{self.moment.snapshot}'".replace("'", "''")
            self.con.execute(f"SELECT * FROM postgres_query('src', '{adopt}')").fetchall()

    def check(self, target: str) -> tuple[str, str, str]:
        """(MATCHED, DIFFERENT or FAILED, why, example of rows that differ): does `target`'s copy hold exactly the source's
        rows? Never raises."""
        if self.table not in self.targets.get(target, []):
            return FAILED, self.problems.get(f"{target}.{self.table}", "no such copy"), ""
        try:
            same, message, example = self._check(target)
            return MATCHED if same else DIFFERENT, message, example
        except Exception as e:
            if self.moment:                       # an error can end the transaction, and the next copy needs one
                self.con.execute("ROLLBACK")
                self._adopt_snapshot()
            return FAILED, redact(f"row check failed: {type(e).__name__}: {e}", self.settings.dsn, self.settings.kind), ""

    def _check(self, target: str) -> tuple[bool, str, str]:
        copy = f"{_quote(target)}.{_quote(self.table)}"
        have = self._describe(copy)
        if [c for c, _ in have] != [c for c, _ in self.columns]:
            return False, (f"Different columns: {', '.join(c for c, _ in self.columns)} in the source, "
                           f"{', '.join(c for c, _ in have)} in the copy."), ""
        exprs = []
        for (name, want), (_, got) in zip(self.columns, have):
            if _family(want) != _family(got):
                return False, f"Column {name!r} is {got} in the copy, expected {want}.", ""
            exprs.append(_quote(name) if want == got else f"CAST({_quote(name)} AS {want})")
        rows, dig = self._digest(copy, exprs)
        if (rows, dig) == (self.rows, self.digest):
            return True, f"{rows:,} rows identical in all {len(exprs)} columns", ""
        return False, *self._explain(copy, exprs, rows)

    def _explain(self, copy: str, exprs: list[str], rows: int) -> tuple[str, str]:
        """How many rows differ, and one from each side (sorted, so they usually pair up)."""
        names = [_quote(c) for c, _ in self.columns]
        typed = ", ".join(f"{e} AS {n}" for e, n in zip(exprs, names))
        h = row_hash(names)
        self.con.execute(f"CREATE OR REPLACE TEMP VIEW __a AS SELECT * FROM {self.source}")
        self.con.execute(f"CREATE OR REPLACE TEMP VIEW __b AS SELECT {typed} FROM {copy}")
        self.con.execute(
            "CREATE OR REPLACE TEMP TABLE __diff AS SELECT h, SUM(n) AS n FROM "
            f"(SELECT {h} AS h, 1 AS n FROM __a UNION ALL SELECT {h}, -1 FROM __b) GROUP BY h HAVING SUM(n) <> 0")
        missing, extra = self.con.execute(
            "SELECT COALESCE(SUM(n) FILTER (n > 0), 0), COALESCE(-SUM(n) FILTER (n < 0), 0) FROM __diff").fetchall()[0]
        if not missing and not extra:
            return "The source changed while it was being checked; run verify again.", ""
        msg = (f"{self.rows:,} rows in the source, {rows:,} in the copy: {missing:,} source rows are not in the copy, "
               f"{extra:,} copy rows are not in the source.")
        example = []
        for label, view, sign in (("source", "__a", ">"), ("copy", "__b", "<")):
            row = self.con.execute(f"SELECT * FROM {view} WHERE {h} IN (SELECT h FROM __diff WHERE n {sign} 0) "
                                   "ORDER BY ALL LIMIT 1").fetchall()
            if row:
                text = ", ".join(str(v) for v in row[0])
                example.append(f"First in the {label}: ({text[:200]}{'…' if len(text) > 200 else ''}).")
        return msg, " ".join(example)
