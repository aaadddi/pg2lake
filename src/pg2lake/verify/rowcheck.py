"""Row-by-row comparison of a copy with its source, in DuckDB.

Totals per column (compare.verify_sql) can't see a value that moved to another row, or text replaced
by text of the same length. Here every whole row is hashed, and the hashes are added up:

  * the sum doesn't depend on row order, so nothing is sorted and memory use stays flat;
  * a row that is missing, extra, duplicated or changed in any column changes the sum.
    (Two different tables could only agree by a 64-bit hash coincidence.)

DuckDB reads both sides, so this works for every kind of source. It is also the reader that made the
copy, so the totals, which Postgres computes itself, stay as an independent second check.
The source is compared after the documented type conversions (export.portable_columns).
A replicated table is read at one moment on both sides (cdc/moment.py). For a copy made once, the fingerprint saved with it
(fingerprint.py) tells whether the copy or the source changed.
"""

from .. import sources
from ..connection.config import Settings, redact
from ..copies.export import _quote, portable_columns, source_query
from ..copies.lakehouse import connect_all
from ..formatting import local_time
from . import fingerprint
from .fingerprint import digest, row_hash

# What a check can end with. Outdated: the source changed after the copy was made, and the copy is intact.
MATCHED, OUTDATED, DIFFERENT, FAILED, WAITING = "matched", "outdated", "different", "failed", "waiting"

_INTEGERS = {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT",
             "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT"}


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


def _as_types(have: list, want: list) -> tuple[list[str], str]:
    """How to read columns `have` as the types of `want`, both [(name, type)]: (an SQL expression per column, ""), or
    ([], why they can't be compared)."""
    if [c for c, _ in have] != [c for c, _ in want]:
        return [], f"Different columns: {', '.join(c for c, _ in want)} in the source, {', '.join(c for c, _ in have)} in the copy."
    exprs = []
    for (name, expected), (_, got) in zip(want, have):
        if _family(expected) != _family(got):
            return [], f"Column {name!r} is {got} in the copy, expected {expected}."
        exprs.append(_quote(name) if expected == got else f"CAST({_quote(name)} AS {expected})")
    return exprs, ""


class RowCheck:
    """One source table, hashed once, to check any number of copies against. A context manager.

    It opens its own DuckDB connection with only this table's copies, so it never touches the
    connections the query engines (or another UI session) are using. Unless the moment has the only one that shows the source
    then: that is used, and an error in it means that the source can't be read any more.
    """

    def __init__(self, settings: Settings, table: str, moment=None, targets: set[str] | None = None):
        """`moment` (cdc.moment.Moment) fixes both sides of a replicated table; without it, the present data is read.
        `targets` are the copies that will be checked (default: all): no other is opened."""
        self.settings, self.table, self.moment = moment.settings if moment else settings, table, moment
        self.problems: dict[str, str] = {}
        self._copies = dict(settings=settings, problems=self.problems, only=table, pinned=moment and {moment.target: moment.metadata},
                            wanted=targets)
        if moment and moment.con:
            # A copy that can't be opened may end the transaction that shows the source. So those are found with another connection.
            con, targets = connect_all(**self._copies)
            con.close()
            self._copies["wanted"] = set(targets)
        self.con, self.targets = connect_all(**self._copies, con=moment and moment.con)
        try:
            if not (moment and moment.con):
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
            from ..sources import logs

            logs.of(self.settings).adopt(self.con, self.moment.snapshot)

    def _after_error(self) -> None:
        """An error ends the transaction, and the next copy needs one. If only this one showed the source, the rest is compared with what
        was read before: its rows were counted and hashed already."""
        if self.moment and self.moment.con:
            self.source = ""
            self.con, self.targets = connect_all(**self._copies)
        elif self.moment:
            self.con.execute("ROLLBACK")
            self._adopt_snapshot()

    def check(self, target: str) -> tuple[str, str, str]:
        """(MATCHED, OUTDATED, DIFFERENT or FAILED, why, example of rows that differ): does `target`'s copy hold exactly the source's
        rows? Never raises."""
        if self.table not in self.targets.get(target, []):
            return FAILED, self.problems.get(f"{target}.{self.table}", "no such copy"), ""
        try:
            same, message, example = self._check(target)
            if same:
                return MATCHED, message, example
            status, reason = self._what_changed(target)
            return status, f"{reason} {message}".lstrip(), example
        except Exception as e:
            self._after_error()
            return FAILED, redact(f"row check failed: {type(e).__name__}: {e}", self.settings.dsn, self.settings.kind), ""

    def _what_changed(self, target: str) -> tuple[str, str]:
        """For a copy that isn't like the source: (OUTDATED or DIFFERENT, which of the two changed)."""
        if self.moment and target == self.moment.target and self.moment.unlogged:
            return OUTDATED, f"{self.moment.unlogged} If it still differs after that, the copy is wrong."
        written, made_at = fingerprint.of_copy(self.settings, self.table, target)
        if written is None:
            return DIFFERENT, ("" if not made_at else
                               "Either the source changed since the copy was made, or the copy is damaged: this copy has no "
                               "fingerprint to tell which. Convert it again to get one.")
        copy = f"{_quote(target)}.{_quote(self.table)}"
        exprs, _ = _as_types(self._describe(copy), written.columns)
        if exprs and self._digest(copy, exprs) == (written.rows, written.digest):
            return OUTDATED, (f"The copy is intact, but the source changed after it was made ({local_time(made_at)}). Convert "
                              "it again to update it.")
        return DIFFERENT, "The copy is damaged or was changed: it no longer holds the rows that were written to it."

    def _check(self, target: str) -> tuple[bool, str, str]:
        copy = f"{_quote(target)}.{_quote(self.table)}"
        have = self._describe(copy)
        exprs, problem = _as_types(have, self.columns)
        if problem:
            return False, problem, ""
        rows, dig = self._digest(copy, exprs)
        if (rows, dig) == (self.rows, self.digest):
            return True, f"{rows:,} rows identical in all {len(exprs)} columns", ""
        return False, *self._explain(copy, exprs, rows)

    def _explain(self, copy: str, exprs: list[str], rows: int) -> tuple[str, str]:
        """How many rows differ, and one from each side (sorted, so they usually pair up)."""
        if not self.source:
            return (f"{self.rows:,} rows in the source, {rows:,} in the copy, and they aren't the same. Which ones can't be shown after the "
                    "error with another copy: check this one alone."), ""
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
