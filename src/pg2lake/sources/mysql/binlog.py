"""MySQL's binlog as the server sends it: places in it, asking for it, and the little that has to be known about each event
to decide whether it is kept (collector.py). The values in the rows are read later, by row_values.py.

The `mysql-replication` library isn't used here, because it doesn't give the original bytes, and after a lost connection it goes
on by itself without checking that nothing is missing.
"""

import re
import struct
import zlib

HEADER = struct.Struct("<IBIIIH")            # time, kind, server, size, where the event ends (its last 32 bits), flags
QUERY, STOP, ROTATE, FORMAT, XID = 2, 3, 4, 15, 16
TABLE_MAP, INCIDENT, PREVIOUS_GTIDS, XA_PREPARE, COMPRESSED = 19, 26, 35, 38, 40
NOTE = 250                                   # not MySQL's: see cascades.py
HEARTBEATS = {27, 41}
GTIDS = {33, 34, 42}                         # each transaction begins with one, also if GTIDs are off
ROWS = {23, 24, 25, 30, 31, 32, 39}
IGNORABLE = 0x80                             # flag: may be skipped by whoever doesn't know the event
FIRST = 4                                    # where the first event of a file starts

REACHABLE = 1 << 32                          # MySQL can't be asked for the log from a place beyond this in a file

_DUMP = 0x12
_OFFSET_BITS = 40
_USERS = re.compile(rb"\s*(((CREATE|ALTER|DROP|RENAME)\s+(USER|ROLE))|GRANT|REVOKE|SET\s+PASSWORD)\b", re.I)


class Damaged(Exception):
    """An event didn't arrive as MySQL wrote it."""


# ---------------------------------------------------------------- places

def position(file: str, offset: int) -> int:
    """A place in the binlog as one number that only goes up: the number of the file, then the place in it. A file is
    usually about 1 GB, but a single transaction can make it much larger."""
    number = int(file.rsplit(".", 1)[1])
    if offset >> _OFFSET_BITS or number >> (63 - _OFFSET_BITS):
        raise ValueError(f"The binlog position {file}:{offset} is too large")
    return number << _OFFSET_BITS | offset


def split(number: int) -> tuple[int, int]:
    """(number of the file, place in it)."""
    return number >> _OFFSET_BITS, number & (1 << _OFFSET_BITS) - 1


def position_text(number: int) -> str:
    """The number of the file and the place in it, such as 000042:1573. The rest of the file's name is Pipeline.log_name."""
    file, offset = split(number)
    return f"{file:06d}:{offset}"


def position_number(text: str) -> int:
    """The reverse of position_text."""
    file, offset = text.split(":")
    return position(f".{file}", int(offset))


# ---------------------------------------------------------------- the stream

class Event:
    """One event. `raw` is exactly what MySQL sent, with the header and the checksum, if there is one."""

    __slots__ = ("raw", "time", "kind", "size", "end", "flags")

    def __init__(self, raw: bytes):
        """Read the header."""
        self.raw = raw
        self.time, self.kind, _, self.size, self.end, self.flags = HEADER.unpack_from(raw)


def stream(conn, file: str, offset: int, replica_id: int, replica_uuid: str, heartbeat_s: float):
    """Every event from this place on, without end. While nothing happens, MySQL sends a heartbeat. The connection can't be
    used for anything else afterwards. Damaged if a checksum is wrong."""
    with conn.cursor() as cursor:
        # The names were changed in 8.0.26, and the old ones still work.
        cursor.execute("SET @master_binlog_checksum = @@GLOBAL.binlog_checksum, @source_binlog_checksum = @@GLOBAL.binlog_checksum, "
                       "@master_heartbeat_period = %s, @source_heartbeat_period = %s, @slave_uuid = %s, @replica_uuid = %s",
                       [int(heartbeat_s * 1e9)] * 2 + [replica_uuid] * 2)
    request = struct.pack("<BIHI", _DUMP, offset, 0, replica_id) + file.encode()
    conn._write_bytes(struct.pack("<I", len(request)) + request)
    conn._next_seq_id = 1
    checksums = False
    while True:
        packet = conn._read_packet()
        if packet.is_eof_packet():
            raise ConnectionError("MySQL ended the log")
        event = Event(packet._data[1:])
        if event.size != len(event.raw):
            raise Damaged("an event has the wrong length")
        if event.kind == FORMAT:
            checksums = event.raw[-5] == 1           # it says so itself, and always has a checksum
        # Events that aren't in the file (end = 0) don't follow the file's setting.
        if (checksums or event.kind == FORMAT) and event.end and not _has_checksum(event.raw):
            raise Damaged("an event has the wrong checksum")
        yield event


def _has_checksum(raw: bytes) -> bool:
    """Are the last 4 bytes the checksum of the rest?"""
    return zlib.crc32(raw[:-4]) == int.from_bytes(raw[-4:], "little")


# ---------------------------------------------------------------- what is in an event

def next_file(event: Event) -> tuple[str, int]:
    """Of a ROTATE event: the file that follows, and where in it."""
    raw = event.raw[:-4] if _has_checksum(event.raw) else event.raw
    return raw[HEADER.size + 8:].decode(), int.from_bytes(raw[HEADER.size:HEADER.size + 8], "little")


def table_id(event: Event) -> bytes:
    """Of a TABLE_MAP or ROWS event: the number that connects them, valid within a transaction."""
    return event.raw[19:25]


def table_name(event: Event) -> tuple[str, str]:
    """Of a TABLE_MAP event: (database, table)."""
    raw, at = event.raw, 27
    names = []
    for _ in range(2):
        length = raw[at]
        names.append(raw[at + 1:at + 1 + length].decode())
        at += length + 2                             # a zero ends each name
    return names[0], names[1]


def database(event: Event) -> str:
    """Of a QUERY event: the database it was run in."""
    raw = event.raw
    start = 32 + int.from_bytes(raw[30:32], "little")
    return raw[start:start + raw[27]].decode("utf-8", "replace")


def sql_mode(event: Event) -> int | None:
    """Of a QUERY event: the session's sql_mode as bits, which decides how its text is read. None if it isn't there.

    The event has a list of variables, each with its number in front. MySQL writes them in order: 0 (flags, 4 bytes), 1 (this)."""
    raw = event.raw
    at, ends = 32, 32 + int.from_bytes(raw[30:32], "little")
    if at < ends and raw[at] == 0:
        at += 5
    return int.from_bytes(raw[at + 1:at + 9], "little") if at + 9 <= ends and raw[at] == 1 else None


def commit_time_us(event: Event) -> int | None:
    """Of the event that begins a transaction: when it was committed on this server, in microseconds since 1970."""
    if event.kind not in (33, 34) or event.size < 68:
        return None
    return int.from_bytes(event.raw[61:68], "little") & (1 << 55) - 1 or None


def one_phase(event: Event) -> bool:
    """Of an XA_PREPARE event: was the transaction committed with it?"""
    return event.raw[HEADER.size] == 1


def statement(event: Event) -> bytes:
    """Of a QUERY event: the SQL."""
    raw = event.raw[:-4] if _has_checksum(event.raw) else event.raw
    database, variables = raw[27], int.from_bytes(raw[30:32], "little")
    return raw[32 + variables + database + 1:]


def concerns(sql: bytes, schema: str, tables: set[str]) -> bool:
    """Could this statement change one of these tables? Rather too often yes than missing one. Statements about users are
    left out: they can hold passwords in hashed form."""
    if _USERS.match(sql):
        return False
    text = sql.decode("utf-8", "replace").casefold()
    if not all(name.isascii() for name in tables) and "\ufffd" in sql.decode("utf-8", "replace"):
        return True                                  # another character set: the name can't be found
    if any(name.replace("`", "``").casefold() in text or name.casefold() in text for name in tables):
        return True
    return schema.casefold() in text and ("database" in text or "schema" in text)
