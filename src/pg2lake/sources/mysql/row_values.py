"""The rows in a binlog event, with each value as the text that the first copy's type is made from (see cdc/values.py).

The `mysql-replication` library connects, splits the log into events and knows the columns. It reads rows only when they
are asked for, so they are read here instead: most values by the library, but text, sets, times and JSON by our own code,
because the library loses or changes some of them. Its private reader is used for the rest, so the version is fixed in
pyproject.toml: run tests/test_mysql_values.py before raising it.
"""

import datetime as dt
import re

from pymysql.protocol import MysqlPacket
from pymysqlreplication.constants import FIELD_TYPE
from pymysqlreplication.event import FormatDescriptionEvent
from pymysqlreplication.packet import BinLogPacketWrapper
from pymysqlreplication.row_event import DeleteRowsEvent, TableMapEvent, UpdateRowsEvent, WriteRowsEvent

from . import json_binary
from .binlog import HEADER

_HEADER = HEADER.size
ROW_EVENTS = [WriteRowsEvent, UpdateRowsEvent, DeleteRowsEvent]

# MySQL's character sets that Python reads the same way: each letter was compared.
_ENCODINGS = {"utf8mb4": "utf-8", "utf8mb3": "utf-8", "utf8": "utf-8", "ascii": "ascii", "latin1": "cp1252",
              "cp1251": "cp1251", "gbk": "gbk"}
_NO_TIMESTAMP = dt.datetime(1970, 1, 1)       # how 0000-00-00 arrives. No real TIMESTAMP is this early

_NUMBERS = {"tinyint", "smallint", "mediumint", "int", "bigint", "float", "double", "bit", "year"}
_TIMES = {"date", "datetime", "timestamp", "time"}
_TEXT = {"char", "varchar", "tinytext", "text", "mediumtext", "longtext"}
_BINARY = {"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"}


def problem(data_type: str, column_type: str, charset: str | None) -> str | None:
    """Why a column can't be replicated exactly, or None if it can. The arguments are DATA_TYPE, COLUMN_TYPE and
    CHARACTER_SET_NAME of information_schema.columns."""
    if data_type in _NUMBERS | _TIMES | _BINARY | {"json"}:
        return None
    if data_type == "decimal":
        digits = int(re.search(r"\d+", column_type)[0])
        return f"type {column_type}: more than 38 digits can't be copied exactly" if digits > 38 else None
    if data_type in _TEXT:
        return None if charset in _ENCODINGS else f"text in the character set {charset}, which can't be replicated exactly yet"
    if data_type in ("enum", "set"):
        if column_type.isascii() or _ENCODINGS.get(charset) == "utf-8":
            return None
        return f"{data_type} values with special letters in the character set {charset}, which can't be replicated exactly yet"
    return f"type {data_type}, which can't be replicated exactly yet"


class _NoConnection:
    """The library asks the connection only what kind of server it is."""
    charset = "utf8mb4"

    def _get_dbms(self) -> str:
        """Not MariaDB."""
        return "mysql"


class Decoder:
    """Turns saved events (collector.py) into the library's, for read_rows. One for each binlog file."""

    def __init__(self, description: bytes):
        """`description` is the event at the start of the binlog file."""
        self._tables, self._version, self._lengths, self._checksums = {}, (0, 0, 0), None, True
        found = self.event(description)
        self._version, self._lengths, self._checksums = found.mysql_version, found.post_header_len, description[-5] == 1

    def event(self, raw: bytes):
        """The library's event, or None if it isn't about rows. The description of a table has to come before its rows."""
        wrapper = BinLogPacketWrapper(
            MysqlPacket(b"\0" + raw, "utf8"), self._tables, _NoConnection(), self._version, self._checksums,
            {*ROW_EVENTS, TableMapEvent, FormatDescriptionEvent}, None, None, None, None, False, False, False, True, False, False,
            self._lengths)
        found = wrapper.event
        if isinstance(found, TableMapEvent):
            self._tables[found.table_id] = found.get_table()
        return found


def describe(file_start: bytes, table_map: bytes) -> bytes:
    """What decode_row needs to know about a table, as MySQL sent it: the event at the start of the binlog file, and the description
    of the table."""
    return len(file_start).to_bytes(4, "little") + file_start + table_map


def _described(description: bytes) -> tuple[bytes, bytes]:
    """The two events in a description."""
    end = 4 + int.from_bytes(description[:4], "little")
    return description[4:end], description[end:]


def columns_in(description: bytes) -> bytes:
    """The part of a description that is the same as long as the table's columns are: without times, places and the table's number."""
    file_start, table_map = _described(description)
    return table_map[_HEADER + 6:len(table_map) - 4 * (file_start[-5] == 1)]


def names_in(description: bytes) -> list[str]:
    """The names of the table's columns."""
    file_start, table_map = _described(description)
    return [c.name for c in Decoder(file_start).event(table_map).get_table().columns]


def decode_row(original: bytes, description: bytes, operation: str) -> tuple[list | None, list | None]:
    """(old, new) from the bytes of one row (see rows_with_bytes): it is put in an event of its own and read like any other."""
    file_start, table_map = _described(description)
    decoder = Decoder(file_start)
    columns = len(decoder.event(table_map).get_table().columns)
    kind, images = {"insert": (30, 1), "update": (31, 2), "delete": (32, 1)}[operation]
    count = bytes([columns]) if columns < 251 else b"\xfc" + columns.to_bytes(2, "little")
    body = (table_map[_HEADER:_HEADER + 6] + b"\0\0" + b"\2\0" + count + b"\xff" * ((columns + 7) // 8 * images) + original
            + b"\0" * (4 * (file_start[-5] == 1)))                                       # room for a checksum, which nobody looks at
    event = decoder.event(HEADER.pack(0, kind, 0, _HEADER + len(body), 0, 0) + body)
    (old, new, again), = rows_with_bytes(event)
    if again != original:
        raise ValueError("The saved bytes of this row don't fit the table's columns")
    return old, new


def read_rows(event):
    """(old, new) for each row of an event: lists with a text or None (NULL) per column. `old` is None for an insert, and
    `new` for a delete."""
    return ((old, new) for old, new, _ in rows_with_bytes(event))


def rows_with_bytes(event):
    """(old, new, both as MySQL sent them) for each row."""
    if any(c.name is None for c in event.columns):
        raise ValueError("The binlog has no column names (binlog_row_metadata must be FULL)")
    present = [event.columns_present_bitmap]
    if isinstance(event, UpdateRowsEvent):
        present.append(event.columns_present_bitmap2)
    count = len(event.columns)
    if any(int.from_bytes(bits, "little") & (1 << count) - 1 != (1 << count) - 1 for bits in present):
        raise ValueError("The binlog has incomplete rows (binlog_row_image must be FULL)")
    readers = [_reader(event, i, column) for i, column in enumerate(event.columns)]
    data = event.packet.packet
    while event.packet.read_bytes < event.event_size:
        begin = data._position
        rows = [_row(event.packet, readers) for _ in present]
        original = data.get_all_data()[begin:data._position]
        if isinstance(event, UpdateRowsEvent):
            yield rows[0], rows[1], original
        else:
            yield (rows[0], None, original) if isinstance(event, DeleteRowsEvent) else (None, rows[0], original)


def _row(packet, readers: list) -> list:
    """One row: a bit per column that says if it is NULL, then the other values."""
    empty = int.from_bytes(packet.read((len(readers) + 7) // 8), "little")
    return [None if empty >> i & 1 else read() for i, read in enumerate(readers)]


def _reader(event, position: int, column):
    """The function that reads the next value of this column as text."""
    kind, packet = column.type, event.packet
    if kind in (FIELD_TYPE.VARCHAR, FIELD_TYPE.STRING):
        return _string(packet, column, 2 if column.max_length > 255 else 1, fixed=kind == FIELD_TYPE.STRING)
    if kind == FIELD_TYPE.BLOB:
        return _string(packet, column, column.length_size)
    if kind == FIELD_TYPE.JSON:
        return lambda: json_binary.to_text(packet.read_length_coded_pascal_string(column.length_size))
    if kind == FIELD_TYPE.TIME2:
        return lambda: _time(packet.read(3 + (column.fsp + 1) // 2))
    if kind == FIELD_TYPE.SET:
        return lambda: _set(packet.read_uint_by_size(column.size), column.set_values)
    if kind not in _AS_TEXT:
        raise ValueError(f"Column {column.name} has a type that can't be replicated (number {kind} in the binlog)")

    as_text, read = _AS_TEXT[kind], event._RowsEvent__read_values_name

    def library():
        """The library's value. It looks up itself whether it is NULL: here it never is."""
        value = read(column, b"\0", 0, False, _ALL, column.unsigned, position)
        return None if value is None else as_text(value)
    return library


class _All:
    """Stands for "every column is in this row", which read_rows has checked."""

    def __getitem__(self, _) -> int:
        """Eight columns at a time."""
        return 0xFF


_ALL = _All()


def _string(packet, column, size: int, fixed: bool = False):
    """The reader for text or bytes with a length of `size` bytes before them."""
    # Not character_set_name: the library says utf8 there for every collation it doesn't know.
    charset = (column.collation_name or "unknown").split("_")[0]
    if charset == "binary":
        # The binlog leaves out the zeros at the end of a BINARY(n)
        width = column.max_length if fixed else 0
        return lambda: "\\x" + packet.read_length_coded_pascal_string(size).ljust(width, b"\0").hex()
    encoding = _ENCODINGS.get(charset)
    if encoding is None:
        raise ValueError(f"Column {column.name} has text in the character set {charset}, which can't be replicated")
    if encoding == "cp1252":
        return lambda: _latin1(packet.read_length_coded_pascal_string(size))
    return lambda: packet.read_length_coded_pascal_string(size).decode(encoding)


def _latin1(data: bytes) -> str:
    """MySQL's latin1 is cp1252, plus the five bytes that cp1252 leaves out."""
    try:
        return data.decode("cp1252")
    except UnicodeDecodeError:
        return "".join(bytes([b]).decode("latin-1" if b in b"\x81\x8d\x8f\x90\x9d" else "cp1252") for b in data)


def _time(data: bytes) -> str:
    """A TIME: hours, minutes and seconds in three bytes, then the fraction, all as one number around a middle value. Zeros at
    the end of the fraction are left out, as in the first copy."""
    bits = 8 * (len(data) - 3)
    number = int.from_bytes(data) - (0x800000 << bits)
    clock, fraction = abs(number) >> bits, abs(number) & (1 << bits) - 1
    text = f"{'-' if number < 0 else ''}{clock >> 12 & 1023:02}:{clock >> 6 & 63:02}:{clock & 63:02}"
    return f"{text}.{fraction:0{bits // 4}}".rstrip("0") if fraction else text


def _set(chosen: int, values) -> str:
    """The chosen values of a SET, in the order of its definition."""
    return ",".join(value for i, value in enumerate(values) if chosen >> i & 1)


def _bit(bits: str) -> str:
    """BIT(1) is true or false in the copy, a longer one bytes."""
    return str(bits == "1").lower() if len(bits) == 1 else f"\\x{int(bits, 2):0{(len(bits) + 7) // 8 * 2}x}"


_AS_TEXT = {
    **dict.fromkeys([FIELD_TYPE.TINY, FIELD_TYPE.SHORT, FIELD_TYPE.INT24, FIELD_TYPE.LONG, FIELD_TYPE.LONGLONG,
                     FIELD_TYPE.DATE, FIELD_TYPE.DATETIME2, FIELD_TYPE.ENUM], str),
    FIELD_TYPE.FLOAT: repr, FIELD_TYPE.DOUBLE: repr,
    FIELD_TYPE.NEWDECIMAL: lambda v: format(v, "f"),
    FIELD_TYPE.TIMESTAMP2: lambda v: None if v == _NO_TIMESTAMP else str(v),
    FIELD_TYPE.YEAR: lambda v: "0" if v == 1900 else str(v),
    FIELD_TYPE.BIT: _bit,
}
