"""A disk of a chosen size for tests. Only what pg2lake is told about free space is made up; the files are real."""

from collections import namedtuple
from pathlib import Path

Usage = namedtuple("Usage", "total used free")


class SmallDisk:
    """Everything below `home` is on it, and nothing else."""

    def __init__(self, home: Path, monkeypatch):
        """Much too large at first: set `size`."""
        self.home, self.size = home, 1 << 40
        monkeypatch.setattr("shutil.disk_usage", self.usage)

    def used(self) -> int:
        """Bytes in its files. One can be deleted meanwhile."""
        total = 0
        for path in self.home.rglob("*"):
            try:
                total += path.stat().st_size if path.is_file() else 0
            except FileNotFoundError:
                pass
        return total

    def usage(self, _folder) -> Usage:
        """In place of shutil.disk_usage."""
        used = self.used()
        return Usage(self.size, used, max(0, self.size - used))

    def leave(self, free: int) -> None:
        """From now on, this much is free."""
        self.size = self.used() + free
