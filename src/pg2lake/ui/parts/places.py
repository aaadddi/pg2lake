"""Where copies are, for the lists the user picks copies from. S3 is only used when they ask for it: copies there say so
in their name, and are only chosen beforehand if there is no copy on this computer.
"""

from ...query.engines import Engine
from ...query.runner import split_key, target_label

IN_S3 = " · in S3"


def in_s3(engine: Engine, target: str, table: str | None = None) -> bool:
    """Whether the copies of a target, or its copy of one table, are in S3. For a target, one there is enough."""
    return any(t == target and table in (None, name) for t, name in engine.in_s3)


def label(engine: Engine, key: str, table: str | None = None) -> str:
    """The name of a copy, with where it is if that is S3."""
    target = split_key(key)[1]
    if not in_s3(engine, target, table):
        return target_label(key)
    everything = all((target, name) in engine.in_s3 for name in engine.targets.get(target, []))
    return target_label(key) + (IN_S3 if table or everything else " · partly in S3")


def chosen_first(engine: Engine, keys: list[str], table: str | None = None) -> list[str]:
    """What to have chosen when a page opens: the copies on this computer or, if there are none, all."""
    return [k for k in keys if not in_s3(engine, split_key(k)[1], table)] or list(keys)
