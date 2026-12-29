"""MySQL's binary JSON, as it is in the binlog, written as the text MySQL itself shows for it.

The library's own reader isn't used: it gives the same for a JSON null and an empty column, and it changes dates, times
and bytes stored inside JSON. Checked against the server's text in tests/test_mysql_values.py.
"""

import base64
import json
import struct

# Kinds of value
_SMALL_OBJECT, _LARGE_OBJECT, _SMALL_ARRAY, _LARGE_ARRAY, _LITERAL = range(5)
_STRING, _OPAQUE = 12, 15
_NUMBERS = {5: "<h", 6: "<H", 7: "<i", 8: "<I", 9: "<q", 10: "<Q", 11: "<d"}
_DOUBLE = 11
_LITERALS = {0: "null", 1: "true", 2: "false"}
# Column types that a value inside JSON can keep, as MySQL numbers them
_TIMESTAMP, _DATE, _TIME, _DATETIME, _DECIMAL = 7, 10, 11, 12, 246
_DIGITS_IN_BYTES = (0, 1, 1, 2, 2, 3, 3, 4, 4, 4)      # bytes that hold 0 to 9 decimal digits


def to_text(data: bytes) -> str:
    """The document as MySQL writes it."""
    return _value(data[0], data, 1) if data else "null"       # MySQL itself reads an empty document as null


def _value(kind: int, data: bytes, at: int) -> str:
    """The value of this kind that starts at `at`."""
    if kind <= _LARGE_ARRAY:
        return _container(data, at, large=kind in (_LARGE_OBJECT, _LARGE_ARRAY), named=kind <= _LARGE_OBJECT)
    if kind == _LITERAL:
        return _LITERALS[data[at]]
    if kind in _NUMBERS:
        number, = struct.unpack_from(_NUMBERS[kind], data, at)
        return double_text(number) if kind == _DOUBLE else str(number)
    if kind == _STRING:
        size, at = _length(data, at)
        return _quoted(data[at:at + size])
    if kind == _OPAQUE:
        size, start = _length(data, at + 1)
        return _opaque(data[at], data[start:start + size])
    raise ValueError(f"Unknown kind of JSON value: {kind}")


def _container(data: bytes, start: int, large: bool, named: bool) -> str:
    """An object (`named`) or array. It starts with its number of entries and its size, then where each key and value is,
    counted from `start`."""
    whole, width = ("<I", 4) if large else ("<H", 2)
    count, = struct.unpack_from(whole, data, start)
    keys = start + 2 * width
    values = keys + (count * (width + 2) if named else 0)
    parts = []
    for i in range(count):
        entry = values + i * (width + 1)
        kind = data[entry]
        if kind in (_LITERAL, 5, 6) or (large and kind in (7, 8)):         # small enough to be in the entry itself
            text = _value(kind, data, entry + 1)
        else:
            text = _value(kind, data, start + struct.unpack_from(whole, data, entry + 1)[0])
        if named:
            key = keys + i * (width + 2)
            at, size = start + struct.unpack_from(whole, data, key)[0], struct.unpack_from("<H", data, key + width)[0]
            text = f"{_quoted(data[at:at + size])}: {text}"
        parts.append(text)
    return ("{%s}" if named else "[%s]") % ", ".join(parts)


def _length(data: bytes, at: int) -> tuple[int, int]:
    """A length of 7 bits per byte, and where the bytes after it start."""
    size = shift = 0
    while True:
        byte, at = data[at], at + 1
        size |= (byte & 0x7F) << shift
        if byte < 0x80:
            return size, at
        shift += 7


def _quoted(text: bytes) -> str:
    """A string or key in quotes."""
    return json.dumps(text.decode(), ensure_ascii=False)


def double_text(number: float) -> str:
    """A double the way MySQL writes it in JSON: like Python, but with exponents only for more than 15 places. With 16 places,
    a number that also has a fraction is written without one."""
    sign, digits, exponent = _shortest(number)
    places = len(digits) + exponent                            # digits before the decimal point
    if not -14 <= places <= 15 and not (places == 16 and exponent < 0):
        rest = f".{digits[1:]}" if len(digits) > 1 else ""
        return f"{sign}{digits[0]}{rest}e{places - 1}"
    if places <= 0:
        return f"{sign}0.{'0' * -places}{digits}"
    if exponent >= 0:
        return f"{sign}{digits}{'0' * exponent}.0"
    return f"{sign}{digits[:places]}.{digits[places:]}"


def _shortest(number: float) -> tuple[str, str, int]:
    """(sign, digits, exponent) with the fewest digits that give this double again."""
    text = repr(number)
    sign, text = ("-", text[1:]) if text[0] == "-" else ("", text)
    mantissa, _, exponent = text.partition("e")
    whole, _, fraction = mantissa.partition(".")
    digits, exponent = (whole + fraction).lstrip("0"), int(exponent or 0) - len(fraction)
    shorter = digits.rstrip("0")
    return (sign, shorter, exponent + len(digits) - len(shorter)) if shorter else (sign, "0", 0)


# ---------------------------------------------------------------- values that JSON itself doesn't have

def _opaque(kind: int, data: bytes) -> str:
    """A value MySQL stored with its column type, such as a date."""
    if kind == _DECIMAL:
        return _decimal(data[0], data[1], data[2:])
    if kind in (_DATE, _DATETIME, _TIMESTAMP, _TIME):
        packed, = struct.unpack("<q", data)
        return f'"{_time(packed) if kind == _TIME else _date(packed, only_day=kind == _DATE)}"'
    return f'"base64:type{kind}:{base64.b64encode(data).decode()}"'


def _date(packed: int, only_day: bool) -> str:
    """A date, or a date and time with six decimals."""
    seconds, micros = packed >> 24, packed & 0xFFFFFF
    day, clock = seconds >> 17, seconds & 0x1FFFF
    year, month = divmod(day >> 5, 13)
    text = f"{year:04}-{month:02}-{day & 31:02}"
    return text if only_day else f"{text} {clock >> 12:02}:{clock >> 6 & 63:02}:{clock & 63:02}.{micros:06}"


def _time(packed: int) -> str:
    """A time with six decimals."""
    clock, micros = abs(packed) >> 24, abs(packed) & 0xFFFFFF
    return f"{'-' if packed < 0 else ''}{clock >> 12 & 1023:02}:{clock >> 6 & 63:02}:{clock & 63:02}.{micros:06}"


def _decimal(precision: int, scale: int, data: bytes) -> str:
    """A decimal: nine digits in four bytes, fewer digits in fewer bytes. Every bit is turned over if it is negative, then
    the first one is turned over in any case."""
    negative = not data[0] & 0x80
    data = bytes([data[0] ^ 0x80]) + data[1:]
    if negative:
        data = bytes(b ^ 0xFF for b in data)
    left, at, digits = precision - scale, 0, ""
    for size in [left % 9, *[9] * (left // 9), *[9] * (scale // 9), scale % 9]:
        if size:
            digits += f"{int.from_bytes(data[at:at + _DIGITS_IN_BYTES[size]]):0{size}}"
            at += _DIGITS_IN_BYTES[size]
    whole = digits[:left].lstrip("0") or "0"
    return f"{'-' if negative else ''}{whole}{f'.{digits[left:]}' if scale else ''}"
