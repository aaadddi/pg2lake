"""Decoder for pgoutput, Postgres's built-in logical replication format (protocol version 1).

Every message is one row of pg_logical_slot_peek_binary_changes. Values stay as the text Postgres
sent (converting them needs the column types: see postgres.CONVERTERS). Message layouts:
https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html
"""

import struct
from dataclasses import dataclass


# Postgres counts microseconds from 2000-01-01; everything else here counts from 1970-01-01.
POSTGRES_EPOCH_US = 946_684_800_000_000


class _Unchanged:
    """Marks a large (TOAST) value that an update didn't change: Postgres leaves it out of the WAL."""

    def __repr__(self) -> str:
        """Its name, so it is recognised in error messages and logs."""
        return "UNCHANGED"


UNCHANGED = _Unchanged()


@dataclass(frozen=True)
class Begin:
    """Start of a transaction. The commit time is Postgres's own clock, in microseconds since 1970."""
    commit_lsn: int
    commit_time_us: int = 0
    transaction_id: int = 0


@dataclass(frozen=True)
class Commit:
    """End of a transaction."""
    end_lsn: int


@dataclass(frozen=True)
class Relation:
    """A table's definition, sent before its first change and again after it changes."""
    id: int
    schema: str
    table: str
    columns: tuple[tuple[str, int, int], ...]     # (name, type oid, type modifier)


@dataclass(frozen=True)
class Insert:
    """A new row."""
    relation: int
    new: list


@dataclass(frozen=True)
class Update:
    """A changed row."""
    relation: int
    old: list | None      # only when the key changed, or with REPLICA IDENTITY FULL
    new: list


@dataclass(frozen=True)
class Delete:
    """A removed row."""
    relation: int
    old: list             # only the key columns are filled in, unless REPLICA IDENTITY FULL


@dataclass(frozen=True)
class Truncate:
    """Tables that were emptied."""
    relations: tuple[int, ...]


def lsn_to_int(lsn: str) -> int:
    """'16/B374D848' -> integer, so positions can be compared."""
    hi, lo = lsn.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)


def lsn_to_str(lsn: int) -> str:
    """Integer -> '16/B374D848', the way Postgres writes a position."""
    return f"{lsn >> 32:X}/{lsn & 0xFFFFFFFF:X}"


class _Reader:
    """Reads the fields of one message in order."""
    def __init__(self, data: bytes):
        """Start after the first byte, which is the message type."""
        self.data, self.pos = data, 1        # byte 0 is the message type

    def unpack(self, fmt: str) -> tuple:
        """Read fixed-size fields, in struct notation."""
        out = struct.unpack_from(fmt, self.data, self.pos)
        self.pos += struct.calcsize(fmt)
        return out

    def char(self) -> bytes:
        """Read one byte."""
        self.pos += 1
        return self.data[self.pos - 1:self.pos]

    def string(self) -> str:
        """Read text that ends with a zero byte."""
        end = self.data.index(b"\0", self.pos)
        s = self.data[self.pos:end].decode()
        self.pos = end + 1
        return s

    def row(self) -> list:
        """Column values as text, None or UNCHANGED."""
        values: list = []
        for _ in range(self.unpack("!H")[0]):
            kind = self.char()
            if kind == b"n":
                values.append(None)
            elif kind == b"u":
                values.append(UNCHANGED)
            elif kind == b"t":
                n = self.unpack("!I")[0]
                values.append(self.data[self.pos:self.pos + n].decode())
                self.pos += n
            else:
                raise ValueError(f"Unexpected value kind {kind!r} in a pgoutput message")
        return values


def decode(data: bytes):
    """One message, or None for kinds that carry no change (origin, type, logical message)."""
    kind, r = data[:1], _Reader(data)
    if kind == b"B":
        commit_lsn, commit_time, transaction_id = r.unpack("!QqI")
        return Begin(commit_lsn, commit_time + POSTGRES_EPOCH_US, transaction_id)
    if kind == b"C":
        return Commit(r.unpack("!BQQ")[2])
    if kind == b"R":
        rel_id = r.unpack("!I")[0]
        schema, table = r.string() or "pg_catalog", r.string()
        _identity, n = r.unpack("!cH")
        columns = []
        for _ in range(n):
            r.char()                         # flag: part of the key
            name = r.string()
            columns.append((name, *r.unpack("!Ii")))
        return Relation(rel_id, schema, table, tuple(columns))
    if kind == b"I":
        rel_id, _new = r.unpack("!Ic")
        return Insert(rel_id, r.row())
    if kind == b"U":
        rel_id, tag = r.unpack("!Ic")
        old = None
        if tag in (b"K", b"O"):
            old = r.row()
            r.char()                         # 'N'
        return Update(rel_id, old, r.row())
    if kind == b"D":
        rel_id, _tag = r.unpack("!Ic")
        return Delete(rel_id, r.row())
    if kind == b"T":
        n, _options = r.unpack("!IB")
        return Truncate(r.unpack(f"!{n}I"))
    if kind in (b"O", b"Y", b"M"):
        return None
    raise ValueError(f"Unknown pgoutput message {kind!r}")
