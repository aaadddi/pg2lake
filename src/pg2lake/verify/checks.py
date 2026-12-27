"""The results of `verify`, kept in warehouse/pg2lake.db: when, at which moment, and what each copy gave.

runner.verify_all saves every check, wherever it was started. A difference's example rows are left out: they are real data
from the table, and a record outlives the rows it is about.
"""

import json
import sqlite3
import time
from contextlib import closing
from dataclasses import asdict, dataclass, field
from pathlib import Path

from ..connection.config import Settings, redact
from ..copies import catalog
from .rowcheck import DIFFERENT, FAILED, MATCHED, OUTDATED, WAITING

KEPT_PER_TABLE = 500         # older ones are removed

SYMBOLS = {MATCHED: "✓", OUTDATED: "↻", DIFFERENT: "✗", FAILED: "✗", WAITING: "…"}
# From worst to best: a table is as good as its worst copy.
SEVERITY = [DIFFERENT, FAILED, WAITING, OUTDATED, MATCHED]

SCHEMA = """
CREATE TABLE IF NOT EXISTS checks (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    table_name  TEXT NOT NULL,
    checked_at  REAL NOT NULL,
    body        TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS checks_by_table ON checks (table_name, id);
"""


@dataclass
class Check:
    """One run of verify on one table.

    results     one dict per copy and engine: key, status, message
    checked_at  when it began, in seconds since 1970
    position    for a replicated table, the place in Postgres's log at which both sides were compared. Copies of different
                replications are compared one after the other; this is the first one's, and each message has its own
    version     the Iceberg version that was read there
    """
    table: str
    results: list[dict]
    checked_at: float
    seconds: float
    position: str = ""
    version: int | None = None
    id: int | None = field(default=None, compare=False)

    @property
    def status(self) -> str:
        """The worst status of its copies."""
        return worst(r["status"] for r in self.results)

    @property
    def matched(self) -> int:
        """How many copies were proven identical."""
        return sum(r["status"] == MATCHED for r in self.results)


@dataclass
class CopyCheck:
    """The newest result for one copy and engine."""
    check: Check
    status: str
    message: str


def worst(statuses) -> str:
    """The worst of some statuses."""
    return min(statuses, key=SEVERITY.index)


def _connect(warehouse: Path) -> sqlite3.Connection:
    """The project database, with the table for checks."""
    warehouse.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(warehouse / "pg2lake.db")
    con.executescript(SCHEMA)
    return con


def save(settings: Settings, table: str, results: list, checked_at: float) -> Check:
    """Save what verify gave for one table (runner.VerifyResult objects), and drop its oldest checks."""
    from ..copies.details import locations

    places = locations(settings, table)                # saved, because a copy can be somewhere else later
    check = Check(table, [{"key": r.key, "status": r.status, "message": redact(r.message, settings.dsn, settings.kind),
                           "location": places.get(r.key.rpartition(":")[2], "")}
                          for r in results], checked_at, time.time() - checked_at, *next(((r.position, r.version) for r in results if r.position), ("", None)))
    body = asdict(check)
    del body["id"]
    with closing(_connect(settings.warehouse)) as con, con:
        check.id = con.execute("INSERT INTO checks (table_name, checked_at, body) VALUES (?, ?, ?)",
                               (table, checked_at, json.dumps(body))).lastrowid
        con.execute("DELETE FROM checks WHERE table_name = ? AND id NOT IN "
                    "(SELECT id FROM checks WHERE table_name = ? ORDER BY id DESC LIMIT ?)", (table, table, KEPT_PER_TABLE))
    return check


def history(warehouse: Path, table: str | None = None, limit: int | None = None) -> list[Check]:
    """Saved checks, newest first, optionally of one table."""
    if not (warehouse / "pg2lake.db").exists():
        return []
    where, args = ("WHERE table_name = ?", [table]) if table else ("", [])
    with closing(_connect(warehouse)) as con:
        rows = con.execute(f"SELECT id, body FROM checks {where} ORDER BY id DESC LIMIT ?",
                           [*args, -1 if limit is None else limit]).fetchall()
    return [Check(**json.loads(body), id=i) for i, body in rows]


def newest(settings: Settings, table: str, keys: list[str], past: list[Check] | None = None) -> dict[str, CopyCheck | None]:
    """For each of these keys the newest result, or None if the copy wasn't checked since it was made. `past`: the table's
    checks, if they were read already."""
    past = history(settings.warehouse, table) if past is None else past
    made, out = _made_at(settings, table), {}
    for key in keys:
        target = key.rpartition(":")[2]
        found = next(((c, r) for c in past for r in c.results if r["key"] == key), None)
        out[key] = (CopyCheck(found[0], found[1]["status"], found[1]["message"])
                    if found and found[0].checked_at >= made.get(target, 0) else None)
    return out


def _made_at(settings: Settings, table: str) -> dict[str, float]:
    """When each copy that stays as it was made was last made. A replicated table changes all the time, so it isn't here."""
    from ..cdc.moment import replicated

    made = {c.format: c.created_at for c in catalog.latest(settings.warehouse, table)}
    for name in ("delta", *(() if replicated(settings, table) else ("iceberg",))):
        if made and (registered := catalog.latest_registration(settings.warehouse, table, name)):
            made[name] = registered.created_at
    return made
