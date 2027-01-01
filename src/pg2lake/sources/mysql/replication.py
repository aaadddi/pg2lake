"""The MySQL side of CDC: the connection, and what the server and the tables need before their changes can be followed.

Nothing here changes the server: a missing setting is shown with the command an administrator can run.
Every requirement was tried on MySQL 8.4 and 9.6, except those of Amazon RDS, which come from its documentation.
"""

import re
import ssl
import zlib
from contextlib import contextmanager
from dataclasses import replace

import pymysql

from ..changes import LOGIN, NETWORK, REPLICATION, SERVER, TABLES, Check, LoginRefused, Table, not_checked
from ..network import shown, why_unreachable
from . import cascades, row_values, source

DAY_S = 86400
# What can go wrong on each version of MySQL, with what was tested. Warnings about the version link to it.
REPORT = "https://github.com/aaadddi/pg2lake/issues/71"
REFUSE_RETENTION_S, WARN_RETENTION_S = 1 * DAY_S, 7 * DAY_S
CONNECTION_ERRORS = (pymysql.err.OperationalError, pymysql.err.InterfaceError)

# Setting -> the value it must have, and why
_LOG_SETTINGS = {
    "binlog_format": ("ROW", "so the log has the changed rows"),
    "binlog_row_image": ("FULL", "so the log has complete rows"),
    "binlog_row_metadata": ("FULL", "so the log has the columns' names and types"),
    "binlog_row_value_options": ("", "so the log has complete JSON values"),
    "binlog_transaction_compression": ("OFF", "because compressed changes can't be read yet"),
}
# A zero date is NULL in the copy, and floats can round: two different keys could become equal.
_INEXACT_KEYS = {"float", "double", "date", "datetime", "timestamp"}


# ---------------------------------------------------------------- connection

@contextmanager
def connect(settings, silence_s: float | None = None):
    """An autocommit connection with the login and TLS options of the settings. If the server says nothing for `silence_s`
    seconds when it should, the connection counts as lost."""
    parts = source._parse(settings.dsn)
    if unknown := {"ssl_crl", "ssl_crlpath"} & set(parts):
        raise ValueError(f"Replication can't use {', '.join(sorted(unknown))} yet")
    conn = pymysql.connect(
        host=parts["host"], port=int(parts.get("port", source.DEFAULT_PORT)), user=parts.get("user"),
        password=parts.get("password", ""), unix_socket=parts.get("socket"), charset="utf8mb4", autocommit=True,
        # How the server writes definitions (cascades.py reads them) and reads our text must not depend on its settings.
        init_command="SET SESSION sql_mode = '', SESSION sql_quote_show_create = 1",
        connect_timeout=int(parts.get("connect_timeout", 10)), read_timeout=silence_s, **_tls(parts))
    try:
        yield conn
    finally:
        conn.close()


def _tls(parts: dict[str, str]) -> dict:
    """The TLS options for PyMySQL. Without any it encrypts if the server can, as DuckDB's reader does."""
    mode = parts.get("ssl_mode", "preferred")
    if mode == "disabled":
        return {"ssl_disabled": True}
    if mode == "preferred" and not any(k.startswith("ssl_") and k != "ssl_mode" for k in parts):
        return {}
    context = ssl.create_default_context(cafile=parts.get("ssl_ca"), capath=parts.get("ssl_capath"))
    context.check_hostname = False                 # DuckDB's reader can't check it either: see source._check_tls
    if mode != "verify_ca":
        context.verify_mode = ssl.CERT_NONE
    if "ssl_cert" in parts:
        context.load_cert_chain(parts["ssl_cert"], parts.get("ssl_key"))
    if "ssl_cipher" in parts:
        context.set_ciphers(parts["ssl_cipher"])
    return {"ssl": context}


def _rows(conn, sql: str, *args) -> list[tuple]:
    """The rows of one query."""
    with conn.cursor() as cursor:
        cursor.execute(sql, args or None)
        return list(cursor.fetchall())


# ---------------------------------------------------------------- the server

def check(conn, schema: str, tables: list[str]) -> list[Check]:
    """Everything CDC needs, in the groups of changes.GROUPS, each with what to do about it. Reads only."""
    show = dict(_rows(conn, "SHOW GLOBAL VARIABLES"))
    out = [Check("network", True, _address(conn), group=NETWORK), Check("login", True, _login(conn), group=LOGIN),
           Check("server", True, _server(show), group=SERVER)]
    if tables:
        out.append(_check_reading(conn, schema, tables))
    return out + [replace(c, group=REPLICATION) for c in _check_replication(conn, schema, tables, show)]


def _address(conn) -> str:
    """Where the connection goes."""
    return "connected on this computer" if conn.unix_socket else f"{shown(conn.host, conn.port)} answers"


def _login(conn) -> str:
    """Who is connected, and is the connection encrypted?"""
    cipher = _rows(conn, "SHOW SESSION STATUS LIKE 'Ssl_cipher'")
    return f"signed in as {_rows(conn, 'SELECT USER()')[0][0].rsplit('@', 1)[0]}" + (
        "" if conn.unix_socket else ", encrypted" if cipher and cipher[0][1] else ", not encrypted")


def _server(show: dict) -> str:
    """Its name and version. Older versions and MariaDB can be copied too, only not replicated."""
    return f"{'MariaDB' if _is_mariadb(show) else 'MySQL'} {show['version']}"


def _check_reading(conn, schema: str, tables: list[str]) -> Check:
    """May this user read the tables? Enough for copying them once. MySQL doesn't show tables on which a user has no right at all."""
    refused = [t for t in tables if _why_unreadable(conn, schema, t)]
    return Check("read tables", not refused, f"can't read {', '.join(refused)}" if refused else "this user may read them", group=TABLES,
                 sql="\n".join(f"GRANT SELECT ON {_quote(schema)}.{_quote(t)} TO {_account(conn)};" for t in refused))


def _why_unreadable(conn, schema: str, table: str) -> str:
    """What MySQL says when this user reads a table, "" if it may."""
    try:
        _rows(conn, f"SELECT 1 FROM {_quote(schema)}.{_quote(table)} LIMIT 0")
    except pymysql.err.MySQLError as error:
        return str(error.args[-1])
    return ""


def visible_tables(conn, schema: str) -> dict[str, bool]:
    """{table: may this user read it?}. MySQL doesn't tell about tables on which a user has no right at all."""
    tables = [name for name, in _rows(conn, "SELECT table_name FROM information_schema.tables WHERE table_schema = %s "
                                            "AND table_type = 'BASE TABLE' ORDER BY 1", schema)]
    return {t: not _why_unreadable(conn, schema, t) for t in tables}


def connection_failed(settings, error: Exception) -> list[Check]:
    """Is it the network or the login? Only called after connecting failed."""
    parts = source._parse(settings.dsn)
    why = " ".join(source.redact(str(error.args[-1] if error.args else error), settings.dsn).split())
    if "socket" in parts:
        address, unreachable = "MySQL", "" if _from_server(error) else why
    else:
        port = parts.get("port", source.DEFAULT_PORT)
        address = shown(parts["host"], port)
        unreachable = "" if _from_server(error) else why_unreachable(parts["host"], port, "MySQL")
    if unreachable:
        return [Check("network", False, f"{address}: {unreachable}", group=NETWORK), *not_checked(NETWORK)]
    return [Check("network", True, f"{address} answers", group=NETWORK), Check("login", False, why, group=LOGIN), *not_checked(LOGIN)]


def _from_server(error: Exception) -> bool:
    """Did the server send this error? The numbers from 2000 to 2999 are for those that a client finds itself."""
    code = error.args[0] if error.args else None
    return isinstance(error, LoginRefused) or isinstance(code, int) and code >= 1000 and not 2000 <= code < 3000


def setup_sql(conn, schema: str, tables: list[str]) -> list[str]:
    """What an administrator can run to add what is missing. Settings that SQL can't change aren't in it: the checks explain those."""
    return [c.sql for c in check(conn, schema, tables) if not c.ok and c.sql]


def _check_replication(conn, schema: str, tables: list[str], show: dict) -> list[Check]:
    """The log, the right to read it, and the tables."""
    version = _check_version(show)
    if not version.ok:
        return [version]
    on_rds = _on_rds(show)
    out = [version, _check_log_on(show, on_rds)]
    out += [_check_setting(show, name, on_rds) for name in _LOG_SETTINGS if name in show]
    out += _check_rights(conn, schema, show)
    if out[1].ok:
        out += _check_what_is_logged(conn, schema, show)
        out += [_check_retention(conn, show, on_rds), _check_hidden(conn)]
    logged = _logs_cascades(show)
    return out + [_check_table(conn, schema, t, logged, show["version"]) for t in tables]


def _on_rds(show: dict) -> bool:
    """Is it Amazon RDS or Aurora?"""
    return show["basedir"].startswith("/rdsdbbin/") or "aurora_version" in show


def _version(show: dict) -> tuple[int, ...]:
    """The server's version as numbers."""
    return tuple(int(n) for n in re.findall(r"\d+", show["version"])[:3])


def _log_status(conn, version: tuple[int, ...]) -> list[tuple]:
    """Where the binlog ends, and which databases it leaves out."""
    return _rows(conn, "SHOW MASTER STATUS" if version < (8, 2) else "SHOW BINARY LOG STATUS")


def log_end(conn) -> tuple[str, int]:
    """The name of the newest binlog file and where it ends."""
    show = {"version": _rows(conn, "SELECT VERSION()")[0][0]}
    return _log_status(conn, _version(show))[0][:2]


def _is_mariadb(show: dict) -> bool:
    """Is it MariaDB, which says that it is MySQL in most places?"""
    return "mariadb" in f"{show['version']} {show.get('version_comment', '')}".lower()


def _check_version(show: dict) -> Check:
    """MySQL 8.0 or later. MariaDB's log is different."""
    if _is_mariadb(show):
        return Check("MySQL version", False, f"this is MariaDB {show['version']}, which can't be replicated yet. See {REPORT}")
    return Check("MySQL version", _version(show) >= (8,), f"{show['version']} (8.0 or later is needed)" + (
        "" if _version(show) >= (8,) else f". See {REPORT}"))


def _how_to_set(name: str, value: str, on_rds: bool) -> str:
    """What an administrator does to change a setting."""
    if on_rds:
        return f"Set {name} to {value or 'an empty value'} in the parameter group"
    return f"Run {_set_sql(name, value)}"


def _set_sql(name: str, value: str) -> str:
    """The command that changes a setting, also for after a restart."""
    return f"SET PERSIST {name} = '{value}';"


def _check_log_on(show: dict, on_rds: bool) -> Check:
    """Is there a binlog at all?"""
    if show["log_bin"] == "ON":
        return Check("binlog", True, "on")
    return Check("binlog", False, "off. " + (
        "Turn on automated backups: Amazon RDS then turns on the binlog" if on_rds else
        "Remove skip-log-bin from the server's configuration, or add log_bin to it, and restart MySQL"))


def _check_setting(show: dict, name: str, on_rds: bool) -> Check:
    """Does a setting of the log have the value that is needed?"""
    needed, why = _LOG_SETTINGS[name]
    ok = show[name].upper() == needed
    return Check(name, ok, (show[name] or "empty") + (
        "" if ok else f"; needs {needed or 'to be empty'}, {why}. {_how_to_set(name, needed, on_rds)}"),
                 sql="" if on_rds else _set_sql(name, needed))


def _check_what_is_logged(conn, schema: str, show: dict) -> list[Check]:
    """Does the log have all changes to this database? Nothing if the user may not ask: that is a failed check already."""
    try:
        log = _log_status(conn, _version(show))
        replica = _rows(conn, "SHOW SLAVE STATUS" if _version(show) < (8, 0, 22) else "SHOW REPLICA STATUS")
    except pymysql.err.OperationalError:
        return []
    only, never = ([name for name in value.split(",") if name] for value in log[0][2:4])
    logged = schema not in never and (not only or schema in only)
    out = [Check("database in the binlog", logged, f"changes to {schema} are logged" if logged else
                 f"changes to {schema} aren't logged. Change binlog-do-db or binlog-ignore-db in the server's configuration "
                 "and restart MySQL")]
    if replica:
        ok = show.get("log_replica_updates", show.get("log_slave_updates")) == "ON"
        out.append(Check("log of a replica", ok, "it logs the changes it receives" if ok else
                         "this server is a replica and doesn't log the changes it receives. Set log_replica_updates = ON in its "
                         "configuration and restart it, or connect to the server it copies from"))
    return out


# ---------------------------------------------------------------- how long the log is kept

def _check_retention(conn, show: dict, on_rds: bool) -> Check:
    """Changes that MySQL deletes before they are read are lost: refuse under a day, warn under a week."""
    try:
        kept = _rds_retention_s(conn, "aurora_version" in show) if on_rds else _retention_s(show)
    except pymysql.err.MySQLError as error:
        return Check("log retention", False, f"can't be read: {error.args[-1]}. Run CALL mysql.rds_show_configuration; as an "
                                             "administrator, and allow this user to run it")
    if kept is None:
        return Check("log retention", True, "the log is never deleted by itself")
    command = ("CALL mysql.rds_set_configuration('binlog retention hours', 168);" if on_rds else
               f"SET PERSIST binlog_expire_logs_seconds = {WARN_RETENTION_S};")
    is_kept = (f"the log is kept for {_duration(kept)}" if kept else
               "'binlog retention hours' isn't set, so the log is deleted as soon as possible")
    advice = (f"If pg2lake can't read it for that long, changes are lost. To keep it for 7 days, an administrator can run "
              f"{command} It takes more disk space on the server{_log_size(conn)}. See {REPORT}")
    if kept < REFUSE_RETENTION_S:
        return Check("log retention", False, f"{is_kept}; at least 24 hours are needed. {advice}", sql=command)
    return Check("log retention", True, is_kept, warning=f"{is_kept}. {advice}" if kept < WARN_RETENTION_S else "")


def _retention_s(show: dict) -> int | None:
    """Seconds after which MySQL deletes its log; None: never."""
    if show.get("binlog_expire_logs_auto_purge") == "OFF":
        return None
    return int(show["binlog_expire_logs_seconds"]) or int(show.get("expire_logs_days", 0)) * DAY_S or None


def _rds_retention_s(conn, aurora: bool) -> int:
    """The same on Amazon RDS and Aurora, which have a setting of their own. Not set means as short as possible on RDS, and
    24 hours on Aurora."""
    found = {name: value for name, value, *_ in _rows(conn, "CALL mysql.rds_show_configuration")}
    return int(found.get("binlog retention hours") or (24 if aurora else 0)) * 3600


def _duration(seconds: int) -> str:
    """A time in days, hours or minutes."""
    size, unit = next(((s, u) for s, u in ((DAY_S, "day"), (3600, "hour")) if seconds >= s), (60, "minute"))
    count = f"{seconds / size:.1f}".removesuffix(".0")
    return f"{count} {unit}{'' if count == '1' else 's'}"


def _log_size(conn) -> str:
    """How much disk the log takes now, if the user may ask."""
    try:
        size = sum(int(row[1]) for row in _rows(conn, "SHOW BINARY LOGS"))
    except pymysql.err.MySQLError:
        return ""
    return f": the log takes {size / 1e9:.1f} GB now" if size >= 1e8 else f": the log takes {size / 1e6:.0f} MB now"


# ---------------------------------------------------------------- changes that aren't logged

def hidden_changes(conn) -> tuple[int, float | None] | None:
    """(sessions that have logging turned off now, when a session last changed that: seconds since 1970). None if this user
    may not ask, or the server doesn't count.

    An administrator can turn the binlog off for their own session, with SET sql_log_bin = 0. What is changed then is in the
    tables, but not in the log. MySQL's statistics only show that it happened, not to which tables, and they start again
    with the server."""
    try:
        if not _rows(conn, "SELECT @@performance_schema")[0][0]:
            return None
        off = _rows(conn, "SELECT COUNT(*) FROM performance_schema.variables_by_thread "
                          "WHERE variable_name = 'sql_log_bin' AND variable_value = 'OFF'")[0][0]
        last = _rows(conn, "SELECT UNIX_TIMESTAMP(MAX(last_seen)) FROM performance_schema.events_statements_summary_by_digest "
                           "WHERE LOWER(digest_text) LIKE 'set %sql_log_bin%' AND count_star > sum_errors")[0][0]
    except pymysql.err.MySQLError:
        return None
    return off, None if last is None else float(last)


def _check_hidden(conn) -> Check:
    """Does somebody make changes that the log doesn't have?"""
    name, found = "changes hidden from the log", hidden_changes(conn)
    if found is None:
        user, host = _rows(conn, "SELECT CURRENT_USER()")[0][0].rsplit("@", 1)
        why = ("can't be checked. An administrator can turn logging off for a session (sql_log_bin = 0), and its changes would be "
               f"missing in the copy. To let pg2lake look for that, run GRANT SELECT ON performance_schema.* TO '{user}'@'{host}';")
        return Check(name, True, "can't be checked", warning=why)
    off, last = found
    if not off and last is None:
        return Check(name, True, "none since MySQL started")
    now = f"{off} open session{'' if off == 1 else 's'} have logging turned off now" if off != 1 else (
        "1 open session has logging turned off now")
    return Check(name, True, now if off else "logging was turned off or on for a session before", warning=(
        (now if off else "Someone has turned logging off or on for a session since MySQL started")
        + " (sql_log_bin). Changes made with logging off don't reach the copy. If that happens after the first copy, copy "
          "the tables again"))


# ---------------------------------------------------------------- rights

def _check_rights(conn, schema: str, show: dict) -> list[Check]:
    """May this user follow the log, and lock the tables for the moment the first copy starts from?"""
    account = _account(conn)
    grants = [row[0] for row in _rows(conn, "SHOW GRANTS")]           # with those of the roles that are turned on
    name = _rows(conn, "SELECT CURRENT_USER()")[0][0].rsplit("@", 1)[0]
    out = []
    for right, where in (("REPLICATION SLAVE", "*.*"), ("REPLICATION CLIENT", "*.*"), ("LOCK TABLES", f"`{schema}`.*")):
        ok = _granted(grants, right, None if where == "*.*" else schema, exact_names=show.get("partial_revokes") == "ON")
        command = f"GRANT {right} ON {where} TO {account};"
        out.append(Check(right, ok, f"{name} has this right" if ok else
                         f"{name} doesn't have this right. An administrator can run {command}", sql=command))
    return out


def _account(conn) -> str:
    """This user as MySQL's GRANT takes it."""
    name, host = _rows(conn, "SELECT CURRENT_USER()")[0][0].rsplit("@", 1)
    return "@".join("'" + part.replace("\\", "\\\\").replace("'", "''") + "'" for part in (name, host))


def _granted(grants: list[str], right: str, schema: str | None, exact_names: bool) -> bool:
    """Do the lines of SHOW GRANTS give a right on the whole server, or on this database? In them, _ and % in the name of a
    database stand for any letters, unless the server has partial_revokes on."""
    given = False
    for line in grants:
        found = re.match(r"(GRANT|REVOKE) (.+?) ON (?:(\*)|`((?:[^`]|``)+)`)\.\* (?:TO|FROM) ", line)
        if not found or not {right, "ALL PRIVILEGES", "ALL"} & {r.strip() for r in found[2].split(",")}:
            continue
        everywhere, name = found[3], (found[4] or "").replace("``", "`")
        if not everywhere and (schema is None or not _is_database(name, schema, exact_names or found[1] == "REVOKE")):
            continue
        if found[1] == "REVOKE":
            return False
        given = True
    return given


def _is_database(pattern: str, schema: str, exact: bool) -> bool:
    """Is this the database that a grant means?"""
    if exact:
        return pattern == schema
    parts = re.findall(r"\\[_%\\]|.", pattern, re.S)
    return bool(re.fullmatch("".join({"_": ".", "%": ".*"}.get(p, re.escape(p[-1])) for p in parts), schema, re.S))


# ---------------------------------------------------------------- tables

def describe_table(conn, schema: str, table: str) -> Table:
    """Read a table's columns and key, and why it can't be replicated, if so. It doesn't touch the table itself, because that waits
    behind an ALTER TABLE or TRUNCATE, for as long as that waits for someone else."""
    found = _rows(conn, "SELECT table_type, engine FROM information_schema.tables WHERE table_schema = %s AND table_name = %s",
                  schema, table)
    if not found:
        return Table(table, [], [], [], ["not found, or this user may not read it"])
    kind, engine = found[0]
    if kind != "BASE TABLE":
        return Table(table, [], [], [], ["not an ordinary table"])
    columns = _rows(conn, "SELECT column_name, data_type, column_type, character_set_name FROM information_schema.columns "
                          "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position", schema, table)
    names, types = [c[0] for c in columns], [c[1] for c in columns]
    keys = sorted(names.index(name) for name, in _rows(
        conn, "SELECT column_name FROM information_schema.statistics WHERE table_schema = %s AND table_name = %s "
              "AND index_name = 'PRIMARY'", schema, table))
    if any(types[i] in _INEXACT_KEYS for i in keys):
        keys = []
    problems = [] if engine == "InnoDB" else [f"its storage engine is {engine}, and only InnoDB can show one exact moment"]
    if not keys and any(name.lower() == "file_row_number" for name in names):
        problems.append("it has no usable primary key, and a column named file_row_number, which pg2lake needs itself")
    problems += [f"column {name}: {why}" for name, *of in columns if (why := row_values.problem(*of))]
    # Like Postgres's type numbers, these only have to differ when a column's type does.
    return Table(table, [(name, zlib.crc32(f"{full} {charset}".encode()), 0) for name, _, full, charset in columns],
                 types, keys, problems)


def _quote(name: str) -> str:
    """A name the way MySQL takes it."""
    return f"`{name.replace('`', '``')}`"


def _check_table(conn, schema: str, table: str, logged: bool, version: str) -> Check:
    """Can this table be replicated, and is there something the user should know about it?"""
    found = describe_table(conn, schema, table)
    problems = list(found.problems)
    if found.columns and (why := _why_unreadable(conn, schema, table)):
        problems.append(f"can't be read: {why}")
    if problems:
        return Check(f"table {table}", False, "; ".join(problems))
    how = ("key: " + ", ".join(found.columns[i][0] for i in found.keys) if found.keys else
           "no usable primary key, so complete rows are compared")
    rules, hidden = ([], []) if logged else cascades.read(conn, schema, [table])
    warning = ""
    if rules:
        parents = sorted({cascades.name_of(rule["parent"], schema) for rule in rules})
        warning = (f"a change in {' or '.join(parents)} can also change rows here through a foreign key, and MySQL {version} doesn't log "
                   f"that. pg2lake then copies this table again by itself, by default at most once an hour. See {REPORT}")
    if hidden:
        warning += (f". This login may not look at {', '.join(hidden)}, so foreign keys that lead there from other tables aren't noticed. "
                    "An administrator can GRANT SELECT on it")
    return Check(f"table {table}", True, how, warning=warning)


def logs_cascades(conn) -> bool:
    """_logs_cascades, asking the server."""
    return _logs_cascades(dict(_rows(conn, "SHOW GLOBAL VARIABLES WHERE Variable_name IN ('version', 'innodb_native_foreign_keys')")))


def _logs_cascades(show: dict) -> bool:
    """Does the log have the rows that a foreign key changes in other tables? Since 9.6, unless it is turned off."""
    return _version(show) >= (9, 6) and show.get("innodb_native_foreign_keys") == "OFF"
