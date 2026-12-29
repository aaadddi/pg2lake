"""What an SQL statement in MySQL's binlog does to the replicated tables. Rows arrive as rows, but TRUNCATE, ALTER TABLE and the
like arrive as the text that somebody typed.

Pure: no database. Only what surely leaves the rows and columns as they are is passed over. The rest stops replication,
because a copy that is quietly wrong is worse.
"""

import re

TRUNCATE, STOP = "truncate", "stop"

_TOKEN = re.compile(r"""
    (?P<skip>\s+|--\s[^\n]*|\#[^\n]*|/\*(?![!M]).*?\*/)       # spaces and comments
  | (?P<version>/\*[!M]+\d*|\*/)                               # /*!40005 TEMPORARY */: MySQL reads what is inside
  | `(?P<name>(?:[^`]|``)*)`
  | (?P<text>'(?:[^'\\]|\\.|'')*'|"(?:[^"\\]|\\.|"")*")
  | (?P<word>[^\s`'"(),.;=/*\#]+)
  | (?P<sign>.)
""", re.X | re.S)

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


def effect(sql: str, database: str, schema: str, tables: set[str]) -> tuple[str, list[str]] | None:
    """(TRUNCATE, the tables it empties), (STOP, the tables it changes), or None if it leaves the replicated tables of `schema` as
    they are. `database` is the one the statement was run in."""
    tokens = _tokens(sql)
    words = " ".join(value.upper() if kind == "word" else value for kind, value in tokens if kind in ("word", "sign"))
    if _HARMLESS.match(words):
        return None
    if re.match(r"DROP (DATABASE|SCHEMA)\b", words):
        dropped = _names(tokens, database)[-1:]
        return (STOP, sorted(tables)) if any(name.casefold() == schema.casefold() for _, name in dropped) else None
    wanted = {name.casefold(): name for name in tables}
    alter = words.startswith("ALTER")
    parts = _parts(tokens) if alter else [tokens]
    named = _names(parts[0] if not alter else _head(tokens), database)
    if alter:                                        # ALTER TABLE a RENAME TO b also concerns b
        named += [n for part in parts for n in _names(part, database) if _as_words(part).startswith("RENAME")
                  and not _HARMLESS_PART.match(_as_words(part))]
    ours = sorted({wanted[name.casefold()] for db, name in named
                   if db.casefold() == schema.casefold() and name.casefold() in wanted})
    if not ours:
        return None
    if words.startswith("TRUNCATE"):
        return TRUNCATE, ours
    if alter and all(_HARMLESS_PART.match(_as_words(part)) for part in parts):
        return None
    return STOP, ours


def _tokens(sql: str) -> list[tuple[str, str]]:
    """(kind, value) without spaces and comments. A quoted name becomes a "name"."""
    out = []
    for found in _TOKEN.finditer(sql):
        kind = found.lastgroup
        if kind == "name":
            out.append((kind, found[kind].replace("``", "`")))
        elif kind not in ("skip", "version"):
            out.append((kind, found[kind]))
    return out


def _as_words(tokens: list) -> str:
    """Tokens as text to compare with. Quoted names can't be taken for keywords."""
    return " ".join(v.upper() if kind == "word" else v if kind == "sign" else "?" for kind, v in tokens)


def _names(tokens: list, database: str) -> list[tuple[str, str]]:
    """Every (database, name) that is written there. Keywords are among them, which does no harm: a table called `table` must be
    quoted."""
    out, i = [], 0
    while i < len(tokens):
        kind, value = tokens[i]
        if kind in ("name", "word", "text"):
            value = value[1:-1] if kind == "text" else value
            if i + 2 < len(tokens) and tokens[i + 1] == ("sign", ".") and tokens[i + 2][0] in ("name", "word", "text"):
                last = tokens[i + 2]
                out.append((value, last[1][1:-1] if last[0] == "text" else last[1]))
                i += 3
                continue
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
