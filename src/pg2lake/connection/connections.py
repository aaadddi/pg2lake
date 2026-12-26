"""The interface's list of connections, in pg2lake-data/connections.json next to the copies.

Passwords are never written: the interface asks for them again after a refresh. Only the list is kept here;
a connection's copies live in its own `home` folder and are not touched when it is removed from the list.
"""

import hashlib
import json
import os
from dataclasses import asdict, dataclass, replace
from pathlib import Path

from .. import sources
from . import config
from .config import Settings


@dataclass(frozen=True)
class Connection:
    """One saved connection. needs_password: it was made with one, which has to be typed again."""
    name: str
    kind: str
    dsn: str                # without password
    schema: str
    home: str
    needs_password: bool
    archived: bool = False  # kept, but out of the way

    @property
    def id(self) -> str:
        """See connection_id()."""
        return connection_id(self.settings())

    def settings(self, password: str | None = None) -> Settings:
        """The Settings that open this connection."""
        return config.make_settings(self.dsn, password, self.schema, self.home, self.kind)


def connection_id(settings: Settings) -> str:
    """The same for the same database and schema, whoever logs in: they share one folder of copies."""
    return hashlib.sha256(f"{settings.kind} {config.source_id(settings)}".encode()).hexdigest()[:12]


def _path() -> Path:
    """Where the list is saved."""
    return Path(config._START_DIR) / "pg2lake-data" / "connections.json"


def load() -> list[Connection]:
    """The saved connections; an error that names the file if it is damaged."""
    try:
        return [Connection(**c) for c in json.loads(_path().read_text())]
    except FileNotFoundError:
        return []
    except (ValueError, TypeError) as e:
        raise ValueError(f"{_path()} can't be read ({e}). Fix or delete it: it only holds the list of "
                         "connections, not the copies.") from None


def _write(items: list[Connection]) -> None:
    """Replace the saved list."""
    path = _path()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps([asdict(c) for c in items], indent=2))
    tmp.replace(path)          # never a half-written list


def add(settings: Settings, name: str = "") -> Connection:
    """Save a connection, replacing an earlier one to the same database and schema, also an archived one."""
    mod = sources.get(settings.kind)
    bare = mod.without_password(settings.dsn)
    c = Connection(name.strip() or default_name(settings), settings.kind, bare, settings.schema, str(settings.home),
                   needs_password=bare != settings.dsn)
    _write([x for x in load() if x.id != c.id] + [c])
    return c


def set_archived(connection_id_: str, archived: bool) -> None:
    """Move a connection to the archive or back."""
    _write([replace(c, archived=archived) if c.id == connection_id_ else c for c in load()])


def remove(connection_id_: str) -> None:
    """Take a connection off the list. Its copies stay on disk."""
    _write([c for c in load() if c.id != connection_id_])


def default_name(settings: Settings) -> str:
    """"shop on db.example.com", or for a Postgres schema other than public "shop.app on ..."."""
    host, _, db = sources.get(settings.kind).identity(settings.dsn, settings.schema)
    schema = f".{settings.schema}" if settings.kind == "postgres" and settings.schema != "public" else ""
    return f"{db}{schema} on {host}"
