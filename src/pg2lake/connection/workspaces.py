"""Where each replication of a connection keeps what it knows.

The first replication, called "main", uses the project's warehouse folder. Every other one has a folder of its own in it:
warehouse/cdc-replications/<name>/, with its own list of Iceberg tables, plan, snapshots, change log and locks. That makes
them independent, and the code that replicates works on one of these folders without knowing about the others.

A workspace is the project's Settings with that folder as the warehouse. Its tables are the target "iceberg@<name>", next
to "iceberg" for the main one. This module only knows names and folders: cdc/replications.py knows what is in them.
"""

import re
from dataclasses import replace

from .config import Settings

MAIN = "main"
FOLDER = "cdc-replications"
ICEBERG = "iceberg"
_NAME = re.compile(r"[a-z0-9][a-z0-9_-]{0,29}")       # it becomes a folder, and part of names in SQL


def check_name(name: str) -> str:
    """The name, if a replication can be called that. ValueError if not."""
    if not _NAME.fullmatch(name):
        raise ValueError(f"A replication can't be called {name!r}. Use up to 30 lowercase letters, digits, - and _, "
                         "starting with a letter or digit")
    return name


def project(settings: Settings) -> Settings:
    """The settings of the whole project, from those of any workspace in it."""
    folder = settings.warehouse
    return replace(settings, warehouse=folder.parent.parent) if folder.parent.name == FOLDER else settings


def workspace(settings: Settings, name: str) -> Settings:
    """The settings one replication works with. Creates nothing."""
    whole = project(settings)
    return whole if name == MAIN else replace(whole, warehouse=whole.warehouse / FOLDER / check_name(name))


def name_of(settings: Settings) -> str:
    """Which replication these settings belong to."""
    return settings.warehouse.name if settings.warehouse.parent.name == FOLDER else MAIN


def every(settings: Settings) -> dict[str, Settings]:
    """{name: workspace} of all that exist on disk, the main one first and always there."""
    root = project(settings).warehouse / FOLDER
    names = sorted(p.name for p in root.iterdir() if p.is_dir() and _NAME.fullmatch(p.name)) if root.is_dir() else []
    return {name: workspace(settings, name) for name in (MAIN, *names)}


def target_of(settings: Settings) -> str:
    """The target under which a workspace's Iceberg tables are read: "iceberg" or "iceberg@<name>"."""
    name = name_of(settings)
    return ICEBERG if name == MAIN else f"{ICEBERG}@{name}"


def is_iceberg(target: str) -> bool:
    """Whether a target is the Iceberg tables of any replication."""
    return target == ICEBERG or target.startswith(f"{ICEBERG}@")


def of_target(settings: Settings, target: str) -> Settings:
    """The workspace that holds a target's Iceberg tables. For any other target, the project."""
    return workspace(settings, target.partition("@")[2] or MAIN)
