"""What an SQL statement in MySQL's binlog does to the replicated tables. Rows arrive as rows, but TRUNCATE, ALTER TABLE and the
like arrive as the text that somebody typed.

Pure: no database. Only what surely leaves the rows and columns as they are is passed over. The rest stops replication,
because a copy that is quietly wrong is worse.
"""

import functools
import re

TRUNCATE, STOP = "truncate", "stop"
ANSI_QUOTES, NO_BACKSLASH_ESCAPES = 1 << 2, 1 << 20          # bits of MySQL's sql_mode

_TOKEN = r"""
    (?P<skip>\s+|--\s[^\n]*|\#[^\n]*|/\*(?![!M]).*?\*/)       # spaces and comments
  | (?P<version>/\*[!M]+\d*|\*/)                               # /*!40005 TEMPORARY */: MySQL reads what is inside
  | `(?P<name>(?:[^`]|``)*)`
  | (?P<text>SINGLE|DOUBLE)
  | (?P<word>[^\s`'"(),.;=/*\#]+)
  | (?P<sign>.)
"""
# Text in quotes. A backslash protects the next character, unless the session's sql_mode says otherwise.
_WITH_BACKSLASH = {"SINGLE": r"'(?:[^'\\]|\\.|'')*'", "DOUBLE": r'"(?:[^"\\]|\\.|"")*"'}
_WITHOUT = {"SINGLE": r"'(?:[^']|'')*'", "DOUBLE": r'"(?:[^"]|"")*"'}

# Statements that don't touch rows or columns, by their first words. CREATE TABLE is harmless too: if the table is there,
# nothing happens (IF NOT EXISTS), and if it isn't, then a DROP or RENAME came first.
_HARMLESS = re.compile(
    r"(CREATE|DROP|ALTER)( OR REPLACE)?( (UNIQUE|FULLTEXT|SPATIAL|ONLINE|OFFLINE|SQL|SECURITY|DEFINER|INVOKER|UNDEFINED|MERGE|ALGORITHM"
    r"|AGGREGATE|TEMPORARY))* (INDEX|TRIGGER|VIEW|PROCEDURE|FUNCTION|EVENT|TEMPORARY TABLE)\b"
    r"|CREATE (TEMPORARY )?TABLE\b|CREATE (DEFINER|ALGORITHM|SQL)\b|DROP TEMPORARY\b|(ANALYZE|OPTIMIZE|CHECK|REPAIR|FLUSH|LOCK|UNLOCK)\b"
    r"|SAVEPOINT\b|RELEASE SAVEPOINT\b|CREATE (DATABASE|SCHEMA)\b|ALTER (DATABASE|SCHEMA)\b|(BEGIN|XA START|XA END)\b")
# The same for each part of an ALTER TABLE: indexes and settings of the whole table. A new PRIMARY KEY isn't one of them.
_HARMLESS_PART = re.compile(
    r"ADD (INDEX|KEY|UNIQUE|FULLTEXT|SPATIAL|FOREIGN KEY|CHECK)\b|ADD CONSTRAINT( \S+)? (UNIQUE|FOREIGN|CHECK)\b"
    r"|DROP (INDEX|KEY|FOREIGN KEY|CHECK|CONSTRAINT)\b|RENAME (INDEX|KEY)\b|ALTER (INDEX|CHECK|CONSTRAINT)\b"
    r"|ALTER (COLUMN )?\S+ (SET (DEFAULT|VISIBLE|INVISIBLE)|DROP DEFAULT)\b|(ENABLE|DISABLE) KEYS\b"
    r"|(COMMENT|AUTO_INCREMENT|ALGORITHM|LOCK|ROW_FORMAT|KEY_BLOCK_SIZE|STATS_\w+|DEFAULT CHARACTER|DEFAULT CHARSET|DEFAULT COLLATE|CHARSET"
    r"|COLLATE|COMPRESSION|MAX_ROWS|MIN_ROWS|AVG_ROW_LENGTH|FORCE)\b|ENGINE =? ?INNODB\b|(WITH|WITHOUT) VALIDATION\b")


# Words of such statements that MySQL doesn't take for a name unless they are quoted
_RESERVED = {"TABLE", "TO", "AS", "IF", "EXISTS", "INTO", "FROM", "INSERT", "UPDATE", "DELETE", "REPLACE", "SELECT", "VALUES", "SET", "WHERE",
             "ALTER", "DROP", "RENAME", "WITH", "AND", "OR", "NOT", "NULL", "IN", "ON", "LOAD", "INFILE", "RESTRICT", "CASCADE"}


def effect(sql: str, database: str, schema: str, tables: set[str], mode: int | None = 0,
           any_case: bool = True) -> tuple[str, list[str]] | None:
    """(TRUNCATE, the tables it empties), (STOP, the tables it changes), or None if it leaves the replicated tables of `schema` as
    they are. `database` is the one the statement was run in, `mode` the session's sql_mode; None if that isn't known.
    `any_case`: are names that differ only in upper and lower case the same on this server?"""
    if mode is None:                                 # then only what every mode agrees on
        found = [effect(sql, database, schema, tables, m, any_case)
                 for m in (0, ANSI_QUOTES, NO_BACKSLASH_ESCAPES, ANSI_QUOTES | NO_BACKSLASH_ESCAPES)]
        return found[0] if found.count(found[0]) == len(found) else (STOP, sorted({t for f in found if f for t in f[1]}))
    same = str.casefold if any_case else str
    tokens = _tokens(sql, mode)
    words = " ".join(value.upper() if kind == "word" else value for kind, value in tokens if kind in ("word", "sign"))
    if _HARMLESS.match(words):
        return None
    if re.match(r"DROP (DATABASE|SCHEMA)\b", words):
        dropped = _names(tokens, database)[-1:]
        return (STOP, sorted(tables)) if any(same(name) == same(schema) for _, name in dropped) else None
    wanted = {same(name): name for name in tables}
    alter = words.startswith("ALTER")
    parts = _parts(tokens) if alter else [tokens]
    if words.startswith("TRUNCATE"):                 # TRUNCATE [TABLE] name
        at = 2 if tokens[1:2] and tokens[1][0] == "word" and tokens[1][1].upper() == "TABLE" else 1
        parts = [tokens[at:at + (3 if tokens[at + 1:at + 2] == [("sign", ".")] else 1)]]
    elif not alter:
        parts = [_changed(tokens)]
    named = _names(parts[0] if not alter else _head(tokens), database)
    if alter:                                        # ALTER TABLE a RENAME TO b also concerns b
        named += [n for part in parts for n in _names(part, database) if _as_words(part).startswith("RENAME")
                  and not _HARMLESS_PART.match(_as_words(part))]
    ours = sorted({wanted[same(name)] for db, name in named if same(db) == same(schema) and same(name) in wanted})
    if not ours:
        return None
    if words.startswith("TRUNCATE"):
        return TRUNCATE, ours
    if alter and all(_HARMLESS_PART.match(_as_words(part)) for part in parts):
        return None
    return STOP, ours


@functools.lru_cache
def _pattern(single_escapes: bool, double_escapes: bool) -> re.Pattern:
    """What finds the tokens, for one way of reading quotes."""
    quotes = (_WITH_BACKSLASH if single_escapes else _WITHOUT)["SINGLE"], (_WITH_BACKSLASH if double_escapes else _WITHOUT)["DOUBLE"]
    return re.compile(_TOKEN.replace("SINGLE", quotes[0]).replace("DOUBLE", quotes[1]), re.X | re.S)


def _tokens(sql: str, mode: int) -> list[tuple[str, str]]:
    """(kind, value) without spaces and comments. A quoted name becomes a "name". With ANSI_QUOTES, "x" is a name too, in which a
    backslash is only a character."""
    out, escapes = [], not mode & NO_BACKSLASH_ESCAPES
    for found in _pattern(escapes, escapes and not mode & ANSI_QUOTES).finditer(sql):
        kind = found.lastgroup
        if kind == "name":
            out.append((kind, found[kind].replace("``", "`")))
        elif kind == "text" and mode & ANSI_QUOTES and found[kind][0] == '"':
            out.append(("name", found[kind][1:-1].replace('""', '"')))
        elif kind not in ("skip", "version"):
            out.append((kind, found[kind]))
    return out


# Where the tables that a statement changes have been named: after that come only columns, values, and tables that are read.
# VALUE isn't among them, because a table can have that name without quotes.
_TABLES_END = {"UPDATE": {"SET"}, "DELETE": {"WHERE"}, "INSERT": {"(", "VALUES", "SELECT", "SET", "TABLE", "WITH"}}
_TABLES_END["REPLACE"] = _TABLES_END["INSERT"]


def _changed(tokens: list) -> list:
    """The part of an UPDATE, DELETE, INSERT or REPLACE with the tables it changes. Any other statement as a whole. After a period,
    MySQL takes every word for a name: shop.set."""
    ends = _TABLES_END.get(tokens[0][1].upper(), set()) if tokens and tokens[0][0] == "word" else set()
    depth = 0
    for i, (kind, value) in enumerate(tokens):
        if not depth and kind in ("word", "sign") and value.upper() in ends and tokens[i - 1] != ("sign", "."):
            return tokens[:i]
        depth += {"(": 1, ")": -1}.get(value, 0) if kind == "sign" else 0
    return tokens


def _as_words(tokens: list) -> str:
    """Tokens as text to compare with. Quoted names can't be taken for keywords."""
    return " ".join(v.upper() if kind == "word" else v if kind == "sign" else "?" for kind, v in tokens)


def _names(tokens: list, database: str) -> list[tuple[str, str]]:
    """Every (database, name) that is written there. Some keywords are among them, which at worst stops replication without need. Text
    in quotes never is a name: where it can be one, _tokens has made it a "name"."""
    out, i = [], 0
    while i < len(tokens):
        kind, value = tokens[i]
        if kind in ("name", "word"):
            if i + 2 < len(tokens) and tokens[i + 1] == ("sign", ".") and tokens[i + 2][0] in ("name", "word"):
                out.append((value, tokens[i + 2][1]))
                i += 3
                continue
            if kind != "word" or value.upper() not in _RESERVED:
                out.append((database, value))
        i += 1
    return out


def _head(tokens: list) -> list:
    """ALTER TABLE and the name of the table."""
    at = next((i for i, t in enumerate(tokens) if t[0] == "word" and t[1].upper() == "TABLE"), 0) + 1
    return tokens[at:at + (3 if tokens[at + 1:at + 2] == [("sign", ".")] else 1)]


def _parts(tokens: list) -> list[list]:
    """What an ALTER TABLE does, split at the commas that aren't within brackets."""
    head = _head(tokens)
    at = next((i for i, t in enumerate(tokens) if t[0] == "word" and t[1].upper() == "TABLE"), 0) + 1 + len(head)
    parts, depth = [[]], 0
    for token in tokens[at:]:
        depth += {("sign", "("): 1, ("sign", ")"): -1}.get(token, 0)
        if token == ("sign", ",") and not depth:
            parts.append([])
        elif token != ("sign", ";"):
            parts[-1].append(token)
    return parts
