"""Changes that MySQL makes in child tables because of a foreign key (ON DELETE CASCADE and the like), and doesn't log before 9.6.

They can't be read from the log, but what causes them can: a deleted parent row, or a changed key that children refer to.
Then the child tables, and all tables below those, may be out of date, and are copied again (cdc/out_of_date.py).

A parent that isn't replicated is watched by the collector, which saves only a note of what happened: no values of that table.

A rule is a foreign key that can change its child table, as a dict, because it is saved with the plan (state.Pipeline.cascades):
    parent, child   [database, table]
    columns         the parent's columns that it refers to
    delete, update  does deleting a parent row, or changing these columns, change the child?
"""

import hashlib
import json
import re

import pymysql

from . import binlog

DELETE, UPDATE = "delete", "update"
_ACTIONS = r"(?:CASCADE|SET NULL|SET DEFAULT)"
_NAME = r"`((?:[^`]|``)+)`"
_NAMES = r"`(?:[^`]|``)+`(?:, `(?:[^`]|``)+`)*"
# A name can have line breaks, so this looks at the whole text, not at each line.
_KEY = re.compile(rf"^ *CONSTRAINT {_NAME} FOREIGN KEY \({_NAMES}\) REFERENCES (?:{_NAME}\.)?{_NAME} \(({_NAMES})\)(.*)", re.MULTILINE)
_NOT_ALLOWED = {1044, 1142}
_KINDS = {**dict.fromkeys((25, 32), DELETE), **dict.fromkeys((24, 31, 39), UPDATE)}         # of events with rows
_CHECKS_OFF = 2                              # flag of such an event: foreign_key_checks = 0, so MySQL changed no child


# ---------------------------------------------------------------- the rules

def read(conn, schema: str, tables: list[str]) -> tuple[list[dict], list[str]]:
    """(the rules that can change these tables, also through others in between; the tables above them that this login may not look
    at, so that nothing is known of what is above those)."""
    rules, hidden, seen = [], [], set()
    left = [(schema, table) for table in tables]
    while left:
        child = left.pop()
        if child in seen:
            continue
        seen.add(child)
        try:
            with conn.cursor() as cursor:
                cursor.execute("SHOW CREATE TABLE " + ".".join(f"`{name.replace('`', '``')}`" for name in child))
                text = cursor.fetchone()[1]
        except pymysql.err.MySQLError as error:
            if error.args[0] not in _NOT_ALLOWED or child[0] == schema and child[1] in tables:
                raise
            hidden.append(name_of(child, schema))
            continue
        found = of_definition(text, child)
        rules += found
        left += [tuple(rule["parent"]) for rule in found]
    return sorted(rules, key=json.dumps), sorted(hidden)


def of_definition(text: str, child: tuple[str, str]) -> list[dict]:
    """The rules in what SHOW CREATE TABLE gives for a table."""
    out = []
    for key in _KEY.finditer(text):
        on = {event: bool(re.search(rf"\bON {event} {_ACTIONS}", key[5])) for event in ("DELETE", "UPDATE")}
        if any(on.values()):
            out.append({"parent": [_plain(key[2]) if key[2] else child[0], _plain(key[3])], "child": list(child),
                        "columns": [_plain(name) for name in re.findall(_NAME, key[4])], "delete": on["DELETE"], "update": on["UPDATE"]})
    return out


def _plain(name: str) -> str:
    """A name without the doubled quotes."""
    return name.replace("``", "`")


def name_of(table, schema: str) -> str:
    """How a table is called in messages: with its database only if that is another one."""
    return table[1] if table[0] == schema else ".".join(table)


def version(rules: list[dict]) -> str:
    """A short text that is another one for other rules."""
    return hashlib.sha256(json.dumps(rules, sort_keys=True).encode()).hexdigest()[:16]


def outside(rules: list[dict], schema: str, tables) -> set[tuple[str, str]]:
    """The parents that aren't replicated: the collector has to watch them."""
    return {tuple(rule["parent"]) for rule in rules} - {(schema, table) for table in tables}


def below(rules: list[dict], tables) -> set[tuple[str, str]]:
    """These tables, and all that a change in them can reach."""
    found, left = set(), [tuple(table) for table in tables]
    while left:
        if (table := left.pop()) not in found:
            found.add(table)
            left += [tuple(rule["child"]) for rule in rules if tuple(rule["parent"]) == table]
    return found


# ---------------------------------------------------------------- what happened to a parent

class Finder:
    """Finds the changes to parent tables that can change others."""

    def __init__(self, rules: list[dict]):
        """The rules by parent."""
        self.rules, self._of = rules, {}
        for rule in rules:
            self._of.setdefault(tuple(rule["parent"]), []).append(rule)

    def needs_rows(self, parent: tuple[str, str], raw: bytes) -> bool:
        """Do the values in this event decide it? For a deleted row they don't."""
        return _action(raw) == UPDATE and any(rule["update"] for rule in self._of.get(parent, ()))

    def find(self, parent: tuple[str, str], raw: bytes, names=(), rows=()) -> tuple[str, tuple[str, ...]] | None:
        """(DELETE, ()) or (UPDATE, the changed columns that children refer to) if this event can change children. `raw` are its bytes,
        `rows` the (old, new) values of an update, and `names` the columns."""
        rules, action = self._of.get(parent, ()), _action(raw)
        if action == DELETE and any(rule["delete"] for rule in rules):
            return DELETE, ()
        if action != UPDATE or not (columns := {c for rule in rules if rule["update"] for c in rule["columns"]}):
            return None
        at = [(i, name) for i, name in enumerate(names) if name in columns]
        changed = {name for old, new in rows for i, name in at if old[i] != new[i]}
        return (UPDATE, tuple(sorted(changed))) if changed else None

    def columns(self, parent: tuple[str, str]) -> tuple[str, ...]:
        """Every column of it that children follow."""
        return tuple(sorted({c for rule in self._of.get(parent, ()) if rule["update"] for c in rule["columns"]}))

    def reached(self, parent: tuple[str, str], action: str, columns) -> set[tuple[str, str]]:
        """The tables that may be out of date after what find() gave."""
        return below(self.rules, [rule["child"] for rule in self._of.get(parent, ())
                                  if rule[action] and (action == DELETE or set(columns) & set(rule["columns"]))])


def _action(raw: bytes) -> str | None:
    """What an event with rows does, if a foreign key can act on it."""
    return None if int.from_bytes(raw[25:27], "little") & _CHECKS_OFF else _KINDS.get(raw[4])


def why(parent: str, action: str) -> str:
    """What happened, for the user."""
    return f"a row was deleted in {parent}" if action == DELETE else f"a key that other tables refer to was changed in {parent}"


# ---------------------------------------------------------------- notes of the collector

def note(event: binlog.Event, parent: tuple[str, str], action: str, columns) -> binlog.Event:
    """A stand-in for an event of a table that isn't replicated: its place in the log and what it did, without any value."""
    text = json.dumps({"parent": parent, "action": action, "columns": columns}).encode()
    return binlog.Event(binlog.HEADER.pack(event.time, binlog.NOTE, 0, event.size, event.end, 0) + text)


def read_note(raw: bytes) -> tuple[tuple[str, str], str, list[str]]:
    """(parent, action, columns)."""
    found = json.loads(raw[binlog.HEADER.size:])
    return tuple(found["parent"]), found["action"], found["columns"]
