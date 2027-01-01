"""What replication from Postgres needs: is it there, and if not, the SQL with which an administrator can add it.

  check               everything, in the groups of changes.GROUPS. Reads only
  connection_failed   the same groups when there is no connection: how far did it get?
  setup_sql           what an administrator has to run, in an order that is safe for the application

pg2lake either makes a publication itself, for which it has to own the tables, or uses one that an administrator made (a
"ready-made" one, given by its name). Then SELECT and REPLICATION are enough, and it never changes a setting of a table.
"""

import re
from dataclasses import dataclass

from psycopg import pq, sql
from psycopg.conninfo import conninfo_to_dict

from ..changes import LOGIN, NETWORK, REPLICATION, SERVER, TABLES, Check, Table, not_checked
from ..network import shown, why_unreachable
from . import replication
from .source import redact

OLDEST = 120000
SUGGESTED_NAME = "pg2lake"
MORE_SLOTS = 5               # how many are suggested, if none is free
ON_RDS = ("in a parameter group of your own (for Aurora, a DB cluster parameter group), attach that to the database, and reboot the "
          "database. Amazon doesn't allow ALTER SYSTEM")
# The names of publications that pg2lake makes itself (cdc.main.CDC._name). It also removes them, so they can't be shared.
OUR_NAMES = re.compile(r"pg2lake_.*_[0-9a-f]{8}")


# ---------------------------------------------------------------- what is there

@dataclass(frozen=True)
class _Rights:
    """A table, and what this user may do with it. hidden: row-level security leaves out rows, without an error."""
    table: Table
    exists: bool
    readable: bool
    owned: bool
    hidden: bool


@dataclass(frozen=True)
class _Found:
    """What the server and this user have. may_publish: the CREATE right on the database."""
    user: str
    version: int
    wal_level: str
    slots: int
    slots_used: int
    on_rds: bool
    may_replicate: bool
    may_publish: bool
    may_use_schema: bool
    tables: list[_Rights]

    @property
    def fit(self) -> list[_Rights]:
        """The tables that can be replicated once the rights and settings are there."""
        return [t for t in self.tables if not t.table.problems]

    @property
    def unreadable(self) -> list[str]:
        """The tables this user may not read."""
        return [t.table.name for t in self.tables if t.exists and not t.readable]

    @property
    def can_make_publication(self) -> bool:
        """May pg2lake publish the tables itself?"""
        return self.may_publish and all(t.owned for t in self.fit)


def _look(conn, schema: str, tables: list[str]) -> _Found:
    """Ask Postgres for all of it. Every user may read these catalogs."""
    show = dict(conn.execute("SELECT name, setting FROM pg_settings WHERE name IN ('wal_level', 'max_replication_slots')").fetchall())
    user, on_rds, may_replicate, may_publish = conn.execute(
        "SELECT current_user::text, r.oid IS NOT NULL, "
        "       me.rolsuper OR me.rolreplication OR COALESCE(pg_has_role(current_user, r.oid, 'MEMBER'), false), "
        "       has_database_privilege(current_database(), 'CREATE') "
        "FROM pg_roles me LEFT JOIN pg_roles r ON r.rolname = 'rds_replication' WHERE me.rolname = current_user").fetchone()
    schema_right = conn.execute("SELECT has_schema_privilege(oid, 'USAGE') FROM pg_namespace WHERE nspname = %s", (schema,)).fetchone()
    rights = {name: found for name, *found in conn.execute(
        "SELECT c.relname::text, has_table_privilege(c.oid, 'SELECT'), pg_has_role(c.relowner, 'USAGE'), row_security_active(c.oid) "
        "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s AND c.relname = ANY(%s)", (schema, tables))}
    return _Found(user, conn.info.server_version, show["wal_level"], int(show["max_replication_slots"]),
                  conn.execute("SELECT count(*) FROM pg_replication_slots").fetchone()[0], on_rds, may_replicate, may_publish,
                  schema_right is None or schema_right[0],
                  [_Rights(replication.describe_table(conn, schema, t), t in rights, *rights.get(t, (False, False, False))) for t in tables])


# ---------------------------------------------------------------- the checks

def check(conn, schema: str, tables: list[str], publication: str = "") -> list[Check]:
    """Everything replication needs, each with what to do about it. `publication`: a ready-made one to use."""
    version = conn.info.server_version
    out = [Check("network", True, _address(conn), group=NETWORK), Check("login", True, _login(conn), group=LOGIN),
           Check("Postgres version", version >= OLDEST, f"{version // 10000}" + ("" if version >= OLDEST else " (12 or later is needed)"),
                 group=SERVER)]
    if version < OLDEST:
        return out + not_checked(SERVER)
    found = _look(conn, schema, tables)
    out += [_check_reading(found, schema), *_check_server(found)]
    if publication:
        return out + [_check_table(t, found, schema, True) for t in found.tables] + [_check_publication(conn, schema, found, publication)]
    return out + [Check("create publication", found.may_publish, f"{found.user} {'has' if found.may_publish else 'lacks'} CREATE on this "
                        "database" + ("" if found.may_publish else ". Or name a publication that an administrator made (--publication)"),
                        group=REPLICATION),
                  *(_check_table(t, found, schema, False) for t in found.tables)]


def visible_tables(conn, schema: str) -> dict[str, bool]:
    """{table: may this user read it?}, also those on which it has no right: Postgres's catalog shows them to everyone."""
    return dict(conn.execute(
        "SELECT c.relname::text, has_schema_privilege(n.oid, 'USAGE') AND has_table_privilege(c.oid, 'SELECT') "
        "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = %s AND c.relkind IN ('r', 'p') ORDER BY 1", (schema,)).fetchall())


def _address(conn) -> str:
    """Where the connection goes."""
    host = conn.info.host
    return "connected on this computer" if not host or host.startswith("/") else f"{shown(host, conn.info.port)} answers"


def _login(conn) -> str:
    """Who is connected, and is the connection encrypted?"""
    local = not conn.info.host or conn.info.host.startswith("/")
    return f"signed in as {conn.info.user}" + ("" if local else ", encrypted" if conn.pgconn.ssl_in_use else ", not encrypted")


def _check_reading(found: _Found, schema: str) -> Check:
    """May this user read the tables? Enough for copying them once."""
    problems = []
    if not found.may_use_schema:
        problems.append(f"no USAGE on the schema {schema}")
    if found.unreadable:
        problems.append(f"no SELECT on {', '.join(found.unreadable)}")
    if hidden := [t.table.name for t in found.tables if t.hidden]:
        problems.append(f"row-level security can hide rows of {', '.join(hidden)}, so a copy could miss them. An administrator can let this "
                        f"user read all rows, of every table it may read, with ALTER ROLE {_quoted(found.user)} BYPASSRLS")
    if not found.tables:
        return Check("read tables", False, f"{found.user} can't see any table in the schema {schema}", group=TABLES)
    return Check("read tables", not problems, "; ".join(problems) or f"{found.user} may read them", group=TABLES)


def _check_server(found: _Found) -> list[Check]:
    """The log, the slots, and the right to use them."""
    logical = found.wal_level == "logical"
    return [
        Check("wal_level", logical, found.wal_level + ("" if logical else
              f"; needs logical. Set rds.logical_replication to 1 {ON_RDS}" if found.on_rds else
              "; needs logical. Run ALTER SYSTEM SET wal_level = 'logical' and restart Postgres "
              "(on a managed service, change its parameter)"), group=REPLICATION),
        Check("replication slots", found.slots_used < found.slots, f"{found.slots_used} of {found.slots} used"
              + ("" if found.slots_used < found.slots else "; needs a free one. Remove a slot in pg_replication_slots that nothing uses any "
                 "more, or raise max_replication_slots " + (ON_RDS if found.on_rds else
                 "and restart Postgres (on a managed service, change its parameter)")),
              freed_by_removal=True, group=REPLICATION),
        Check("replication role", found.may_replicate, f"{found.user} {'may' if found.may_replicate else 'may not'} replicate"
              + ("" if found.may_replicate else f"; run {_role_sql(found)}"), group=REPLICATION)]


def _role_sql(found: _Found) -> str:
    """How this user gets the right to replicate."""
    user = _quoted(found.user)
    return f"GRANT rds_replication TO {user}" if found.on_rds else f"ALTER ROLE {user} REPLICATION"


def _check_table(rights: _Rights, found: _Found, schema: str, ready_made: bool) -> Check:
    """Can this table be replicated? With a ready-made publication, its settings have to be right already."""
    table, problems = rights.table, list(rights.table.problems)
    if rights.exists and not found.may_use_schema:
        problems.append(f"this user has no USAGE on the schema {schema}")
    if rights.exists and not rights.readable:
        problems.append("this user may not read it")
    if rights.exists and not rights.owned and not ready_made:
        problems.append("this user doesn't own the table, so it can't publish it. An administrator can make a publication for it "
                        "(--publication)")
    if ready_made and rights.exists and table.needs_full:
        problems.append("Postgres doesn't log complete old rows, which this table needs: it has no usable primary key. An administrator "
                        "can set REPLICA IDENTITY FULL" if not table.keys else
                        "its REPLICA IDENTITY isn't its primary key. An administrator can set REPLICA IDENTITY FULL")
    return Check(f"table {table.name}", not problems, "; ".join(problems) or _describe_matching(table), group=REPLICATION)


def _describe_matching(table: Table) -> str:
    """How the rows of a table that can be replicated are recognised in the copy."""
    how = ("key: " + ", ".join(table.columns[i][0] for i in table.keys) if table.keys else
           "no usable primary key, so complete rows are compared")
    return how + ("; setup turns on REPLICA IDENTITY FULL" if table.needs_full else "")


def _check_publication(conn, schema: str, found: _Found, name: str) -> Check:
    """Does this publication send every change to the tables?"""
    if OUR_NAMES.fullmatch(name):
        return Check("publication", False, f"{name} belongs to a replication that pg2lake set up, and disappears with it", group=REPLICATION)
    tables = [t.table.name for t in found.tables if t.exists]
    publication = replication.read_publication(conn, name, schema, tables)
    if publication is None:
        fitting = _fitting(conn, schema, tables)
        return Check("publication", False, f"there is no publication {name}" + (f". These have the tables: {', '.join(fitting)}" if fitting
                     else ""), group=REPLICATION)
    problems = publication_problems(publication, tables)
    # Tried: Postgres refuses the first for a table that a publication names, and still sends its changes after the second.
    warning = (f"{name} publishes everything, or a whole schema, instead of naming {', '.join(sorted(publication.unnamed))}. If such a table is "
               "made UNLOGGED or moved to another schema for a while, its changes are lost without a trace. A publication that names the "
               "tables avoids that") if publication.unnamed and not problems else ""
    return Check("publication", not problems, "; ".join(problems) or f"{name} sends every change to the tables", warning, group=REPLICATION)


def publication_problems(publication: replication.Publication, tables: list[str]) -> list[str]:
    """Why changes to these tables would be missing."""
    out = []
    if missing := [t for t in tables if t not in publication.tables]:
        out.append(f"{publication.name} doesn't have {', '.join(missing)}")
    if parts := _only_as_parts(publication, tables):
        out.append(f"{publication.name} has {', '.join(parts)} only as part of a partitioned table, so pg2lake couldn't notice if that is "
                   "taken out for a while. It has to name them")
    if publication.left_out:
        out.append(f"{publication.name} doesn't send {', '.join(publication.left_out)}")
    if publication.via_root:
        out.append(f"{publication.name} has publish_via_partition_root, with which changes to a partition can be missing without a trace")
    if publication.filtered:
        out.append(f"{publication.name} leaves out rows or columns of {', '.join(sorted(publication.filtered))}, so the copy could never match")
    return out


def _only_as_parts(publication: replication.Publication, tables: list[str]) -> list[str]:
    """The tables that are only published because the partitioned table they belong to is."""
    return [t for t in tables if t in publication.tables and not publication.tables[t][1]]


def _fitting(conn, schema: str, tables: list[str]) -> list[str]:
    """The ready-made publications that send every change to all these tables."""
    names = [r[0] for r in conn.execute("SELECT pubname::text FROM pg_publication ORDER BY 1") if not OUR_NAMES.fullmatch(r[0])]
    read = [replication.read_publication(conn, name, schema, tables) for name in names] if tables else []
    return [p.name for p in read if p and not publication_problems(p, tables)]


# ---------------------------------------------------------------- without a connection

def connection_failed(settings, error: Exception) -> list[Check]:
    """Is it the network or the login? Only called after connecting failed."""
    given = {o.keyword.decode(): o.val.decode() for o in pq.Conninfo.get_defaults() if o.val} | conninfo_to_dict(settings.dsn)
    why = _why(redact(str(error), settings.dsn))
    host = str(given.get("hostaddr") or given.get("host") or "")
    if not host or host.startswith("/"):                         # a socket of this computer
        if "FATAL:" in why:                                      # only a server says that
            return [Check("network", True, "Postgres answers on this computer", group=NETWORK), Check("login", False, why, group=LOGIN),
                    *not_checked(LOGIN)]
        return [Check("network", False, why, group=NETWORK), *not_checked(NETWORK)]
    hosts, ports = host.split(","), str(given.get("port") or 5432).split(",")
    tried = {shown(h, p): why_unreachable(h, p, "Postgres") for h, p in zip(hosts, ports if len(ports) == len(hosts) else ports[:1] * len(hosts))}
    if reached := [address for address, problem in tried.items() if not problem]:
        return [Check("network", True, f"{reached[0]} answers", group=NETWORK), Check("login", False, why, group=LOGIN), *not_checked(LOGIN)]
    return [Check("network", False, "; ".join(f"{address}: {problem}" for address, problem in tried.items()), group=NETWORK),
            *not_checked(NETWORK)]


def _why(error: str) -> str:
    """What the server said, once: libpq repeats it for every address of the host, and with encryption and without."""
    said = list(dict.fromkeys(m.strip() for m in re.findall(r"port \d+ failed: (.+)", error)))
    if any("PAM authentication failed" in m for m in said):       # how Amazon RDS refuses a user that signs in with IAM
        return ("the server didn't accept the password (PAM authentication failed). On Amazon RDS, this user signs in with an IAM token "
                "instead: it is wrong, or older than 15 minutes. Get a new token and enter it as the password")
    return "; ".join(said) or " ".join(error.split())


# ---------------------------------------------------------------- the SQL for an administrator

def _quoted(*names: str) -> str:
    """A name, or schema and name, as SQL takes it."""
    return sql.Identifier(*names).as_string(None)


def setup_sql(conn, schema: str, tables: list[str], publication: str = "") -> tuple[list[str], str]:
    """(what an administrator has to run, the name of the publication to use then). Without statements, nothing is missing that SQL can
    add. The name stays empty if pg2lake can make the publication itself."""
    if conn.info.server_version < OLDEST:
        return [], publication
    found = _look(conn, schema, tables)
    out, user = [], _quoted(found.user)
    if found.wal_level != "logical" and not found.on_rds:          # there, only a parameter group can change it: the check says so
        out.append("ALTER SYSTEM SET wal_level = 'logical';  -- then restart Postgres. On a managed service, change its parameter instead")
    if found.slots_used >= found.slots and not found.on_rds:
        out.append(f"ALTER SYSTEM SET max_replication_slots = {found.slots_used + MORE_SLOTS};  -- then restart Postgres. On a managed "
                   "service, change its parameter instead. Not needed if you remove a slot that nothing uses any more")
    if not found.may_replicate:
        out.append(f"{_role_sql(found)};")
    if not found.may_use_schema:
        out.append(f"GRANT USAGE ON SCHEMA {_quoted(schema)} TO {user};")
    if found.unreadable:
        out.append(f"GRANT SELECT ON {', '.join(_quoted(schema, t) for t in found.unreadable)} TO {user};")
    if not found.fit or (not publication and found.can_make_publication):
        return out, publication
    name, publish = _publication_sql(conn, schema, [t.table.name for t in found.fit], publication)
    return out + _safely([f"ALTER TABLE {_quoted(schema, t.table.name)} REPLICA IDENTITY FULL;" for t in found.fit if t.table.needs_full],
                         publish), name


def _safely(settings: list[str], publish: list[str]) -> list[str]:
    """The settings of tables before they are published, and both or neither: Postgres refuses the application's updates to a
    published table whose rows it can't identify. Rather than make the application wait for long, it gives up."""
    if not settings:
        return publish
    return ["BEGIN;", f"SET LOCAL lock_timeout = '{replication.LOCK_WAIT_S}s';", *settings, *publish, "COMMIT;"]


def _publication_sql(conn, schema: str, tables: list[str], wanted: str) -> tuple[str, list[str]]:
    """(name, statements) for a publication that sends every change to these tables. One that leaves something out isn't changed,
    because others may use it as it is."""
    listed = ", ".join(_quoted(schema, t) for t in tables)
    if not wanted and (fitting := _fitting(conn, schema, tables)):
        return fitting[0], []
    there = replication.read_publication(conn, wanted, schema, tables) if wanted and not OUR_NAMES.fullmatch(wanted) else None
    if there and not there.left_out and not there.via_root and not there.filtered:
        missing = [t for t in tables if t not in there.tables] + _only_as_parts(there, tables)
        return wanted, [f"ALTER PUBLICATION {_quoted(wanted)} ADD TABLE {_quoted(schema, t)};" for t in missing]
    name = _free_name(conn) if there or not wanted or OUR_NAMES.fullmatch(wanted) else wanted
    return name, [f"CREATE PUBLICATION {_quoted(name)} FOR TABLE {listed};"]


def _free_name(conn) -> str:
    """A name for a new publication."""
    taken = {r[0] for r in conn.execute("SELECT pubname::text FROM pg_publication")}
    return next(name for n in range(1, len(taken) + 2) if (name := SUGGESTED_NAME if n == 1 else f"{SUGGESTED_NAME}_{n}") not in taken)


def undo_sql(schema: str, p) -> list[str]:
    """What an administrator can run after a replication with a ready-made publication was removed, if nothing else uses that."""
    if not p.ready_made:
        return []
    return [f"DROP PUBLICATION {_quoted(p.publication)};",
            *(f"ALTER TABLE {_quoted(schema, t)} REPLICA IDENTITY DEFAULT;" for t in p.tables if not p.keys[t])]
