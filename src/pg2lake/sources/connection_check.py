"""Tests a connection before it is saved: what works with this login, what is missing, and the SQL that adds it.

The checks are those of replication (logs.py), for every table, because they also cover what a one-time copy needs: the groups before
REPLICATION. Reads only, and creates nothing on this computer.
"""

from contextlib import ExitStack
from dataclasses import dataclass, field, replace

from .. import sources
from . import logs
from .changes import GROUPS, LOGIN, NETWORK, REPLICATION, TABLES, Check, LoginRefused

CONNECT_S = 10
SILENCE_S = 30               # for a server that accepts the connection and then says nothing


@dataclass
class Report:
    """checks       sorted by changes.GROUPS, with one for each table, called "table <name>"
    tables       how many were checked: those this user can read, or all if it can't read any
    sql          what an administrator can run to add what is missing
    publication  a ready-made one that has every table, if this user needs that because it can't make one
    unreadable   the other tables, as far as the source tells
    empty        the connection works, but there is no table to copy"""
    checks: list[Check]
    tables: int = 0
    sql: list[str] = field(default_factory=list)
    publication: str = ""
    unreadable: list[str] = field(default_factory=list)
    empty: bool = False

    def of(self, group: str) -> list[Check]:
        """The checks of one group, without those of single tables."""
        return [c for c in self.checks if c.group == group and not c.name.startswith("table ")]

    @property
    def refused(self) -> dict[str, str]:
        """{table that can't be replicated: why}"""
        return {c.name.removeprefix("table "): c.detail for c in self.checks if c.name.startswith("table ") and not c.ok}

    @property
    def can_copy(self) -> bool:
        """Is everything there for copying tables once?"""
        return all(c.ok for c in self.checks if c.group != REPLICATION)

    @property
    def can_replicate(self) -> bool:
        """Is everything there for replicating at least one table?"""
        return self.can_copy and all(c.ok for c in self.of(REPLICATION)) and len(self.refused) < self.tables


def check_connection(settings) -> Report:
    """Test the connection of these settings. Raises only what isn't about the network, the login or rights, such as a wrong option."""
    settings = sources.impatient(settings, CONNECT_S)
    try:
        source = logs.of(settings)
    except ImportError as error:                     # the package for replication isn't installed; copying works without it
        return _only_copying(settings, str(error))
    with ExitStack() as held:
        try:
            conn = held.enter_context(source.connect(settings, SILENCE_S))
        except (*source.CONNECTION_ERRORS, LoginRefused) as error:
            return Report(source.connection_failed(settings, error))
        return _look(settings, source, conn)


def _look(settings, source, conn) -> Report:
    """All checks, on an open connection. Tables that this user can't read may be left out on purpose, so they are only a problem if it
    can't read any."""
    schema, seen = settings.schema, source.visible_tables(conn, settings.schema)
    if not seen:                                     # the server can be ready for replication all the same
        checks = [*(c for c in source.check(conn, schema, []) if c.group != TABLES), _no_tables(schema, source.schemas(conn), source.SHOWS_ALL_TABLES)]
        return Report(sorted(checks, key=lambda c: GROUPS.index(c.group)), sql=source.setup_sql(conn, schema, [])[0], empty=True)
    tables = [t for t, may_read in seen.items() if may_read] or list(seen)
    unreadable = [t for t in seen if t not in tables]
    report = Report(source.check(conn, schema, tables), len(tables), *source.setup_sql(conn, schema, tables), unreadable)
    if report.publication:                           # this user can't make one. Is it there, or part of the SQL?
        with_it = replace(report, checks=source.check(conn, schema, tables, report.publication))
        # It doesn't need the tables that can't be replicated anyway.
        refused = with_it.refused
        fit = [t for t in tables if t not in refused]
        found = next((c for c in source.check(conn, schema, fit, report.publication) if c.name == "publication"), None)
        if found and found.ok:
            return replace(with_it, checks=[found if c.name == "publication" else c for c in with_it.checks])
    return replace(report, publication="")


def _no_tables(schema: str, others: list[str], certain: bool) -> Check:
    """There is nothing to copy: an empty database, or the wrong name? `others` have tables. If the source hides tables from users without
    rights, that can be why, so it isn't `certain`."""
    return Check("read tables", False, f"there are no tables in {schema}" + ("" if certain else ", or none that this user may see")
                 + (f". There are tables in: {', '.join(others)}" if others else ""), group=TABLES)


def _only_copying(settings, why: str) -> Report:
    """Test without the package that replication needs."""
    seen = sources.list_tables(settings)             # its error says what is wrong
    unreadable = sources.get(settings.kind).unreadable(settings, seen)
    tables = [t for t in seen if t not in unreadable]
    reading = (_no_tables(settings.schema, sources.list_schemas(settings), False) if not seen else Check("read tables", True, "", group=TABLES) if tables else
               Check("read tables", False, f"can't read {', '.join(unreadable)}", group=TABLES))
    return Report([Check("network", True, "the server answers", group=NETWORK), Check("login", True, "signed in", group=LOGIN),
                   reading, Check("replication", False, why, group=REPLICATION, skipped=True)],
                  len(tables or seen), unreadable=unreadable if tables else [], empty=not seen)
