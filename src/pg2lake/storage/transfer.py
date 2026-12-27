"""Copies files between folders on this computer and folders in S3, in every direction."""

import shutil
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

from ..copies.catalog import is_s3
from . import s3


def copy_files(source: str, target: str, names: dict[str, int], copied: Callable[[int], None]) -> None:
    """Copy files below the folder `source` to the same names below `target`. `names` is {name: bytes}. After each file,
    copied(bytes) is called; if it raises, the copying stops."""
    pool = ThreadPoolExecutor(s3.PARALLEL)
    try:
        jobs = {pool.submit(_copy_file, source, target, name): size for name, size in names.items()}
        for job in as_completed(jobs):
            job.result()
            copied(jobs[job])
    finally:
        pool.shutdown(cancel_futures=True)              # waits for the files already begun


def _copy_file(source: str, target: str, name: str) -> None:
    """One file. Inside S3 it doesn't pass through this computer."""
    if is_s3(source) and is_s3(target):
        s3.copy(source, target, {name: name})
    elif is_s3(target):
        s3.upload(Path(source), [name], target)
    else:
        path = Path(target) / name
        path.parent.mkdir(parents=True, exist_ok=True)
        if is_s3(source):
            s3.download(source, name, path)
        else:
            shutil.copyfile(Path(source) / name, path)


def check_space(folder: Path, needed: int) -> None:
    """ValueError if a disk of this computer hasn't room for that many bytes."""
    from ..formatting import human

    existing = next(parent for parent in (folder, *folder.parents) if parent.exists())
    if (free := shutil.disk_usage(existing).free) < needed:
        raise ValueError(f"There isn't enough room in {folder}: {human(needed)} are needed, {human(free)} are free")
