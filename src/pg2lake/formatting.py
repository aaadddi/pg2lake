"""Times, durations, sizes and counts as text, the same in the command line and the interface."""

import time
from datetime import UTC, datetime

PERIODS = {"Last hour": 3600, "Last 24 hours": 86400, "Last 7 days": 7 * 86400, "All": None}


def human(n: float) -> str:
    """Bytes as a short human size: 512 B, 1.5 KB, 140.8 MB."""
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if abs(n) < 1024 or unit == "TB":
            return f"{n:,.1f} {unit}" if unit != "B" else f"{int(n)} B"
        n /= 1024
    return str(n)


def counted(count: int, noun: str, plural: str = "") -> str:
    """A number with its noun: "1 change", "2,000 changes"."""
    return f"{count:,} {noun if count == 1 else plural or noun + 's'}"


def period_start(period: str) -> float | None:
    """When one of PERIODS began, in seconds since 1970; None for all of them."""
    return time.time() - PERIODS[period] if PERIODS[period] else None


def shorten(text: str, length: int = 60) -> str:
    """Text cut to a length that fits in a table cell."""
    return text if len(text) <= length else text[:length].rstrip() + "…"


def plain(text: str) -> str:
    """Text from the database, with the characters escaped that Markdown would act on."""
    return escaped(shorten(text, 80))


def escaped(text: str) -> str:
    """The same for a text that must stay complete, such as an explanation."""
    return "".join("\\" + c if c in "\\`*_{}[]()<>#+-.!|~$:" else c for c in text)


def local_time(moment: datetime | float) -> str:
    """A time in this computer's time zone: 2026-12-24 16:05:12 IST."""
    return _as_datetime(moment).astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")


def exact_time(moment: datetime | float) -> str:
    """A time with microseconds, in this computer's time zone and in UTC, for evidence."""
    moment = _as_datetime(moment)
    local = moment.astimezone()
    return f"{local:%Y-%m-%d %H:%M:%S.%f %Z} ({moment.astimezone(UTC):%Y-%m-%d %H:%M:%S.%f} UTC)"


def _as_datetime(moment: datetime | float) -> datetime:
    """Seconds since 1970 as a datetime; a datetime stays as it is."""
    return moment if isinstance(moment, datetime) else datetime.fromtimestamp(moment, UTC)


def time_ago(moment: float) -> str:
    """How long ago a time was: "40 s ago", "5 min ago", "3 h ago"."""
    seconds = max(0, time.time() - moment)
    if seconds < 90:
        return f"{seconds:.0f} s ago"
    if seconds < 5400:
        return f"{seconds / 60:.0f} min ago"
    if seconds < 48 * 3600:
        return f"{seconds / 3600:.0f} h ago"
    return f"{seconds / 86400:.0f} days ago"


def duration_label(seconds: float) -> str:
    """A duration in words, in the largest unit that fits evenly: "5 minutes", "1 day"."""
    for size, unit in ((86400, "day"), (3600, "hour"), (60, "minute")):
        if seconds >= size and seconds % size == 0:
            return counted(int(seconds // size), unit)
    return f"{seconds:g} second{'s' if seconds != 1 else ''}"
