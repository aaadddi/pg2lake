"""Amazon S3, and services that work like it (MinIO, Cloudflare R2, ...): files in a bucket.

A place is written "s3://bucket/folder". pyarrow's S3 client does the work here; DuckDB reads with its own
(`attach`). Both use the same login: config.s3_login(), or whatever AWS's own tools would find.
Every function raises ValueError with a readable reason if S3 refuses.
"""

import re
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from functools import lru_cache
from pathlib import Path

from .catalog import is_s3
from .duck import load_extension
from .folders import UNSAFE_CHARACTERS

PREFIX = "s3://"
PARALLEL = 8                 # files sent at the same time
BUFFER = 8 * 1024 * 1024
REASONS = {
    "NO_SUCH_BUCKET": "the bucket doesn't exist",
    "ACCESS_DENIED": "access denied: the login needs to list, read, write and delete files there",
    "INVALID_ACCESS_KEY_ID": "S3 doesn't know this access key",
    "SIGNATURE_DOES_NOT_MATCH": "the secret key is wrong",
    "EXPIRED_TOKEN": "the login has expired",
    "NETWORK_CONNECTION": "the server doesn't answer",
}


def clean(text: str) -> str:
    """The place a user typed as "s3://bucket/folder", or ValueError. Doesn't connect."""
    bucket, _, folder = text.strip()[len(PREFIX):].partition("/")
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise ValueError("That isn't a bucket name. Use s3://bucket/folder; the login goes in pg2lake.toml, not in the address")
    parts = [p for p in folder.split("/") if p]
    if bad := sorted(set(folder) & set(UNSAFE_CHARACTERS)):
        raise ValueError(f"The path can't contain {' '.join(bad)}")
    if any(p in (".", "..") for p in parts):
        raise ValueError("The path can't contain . or .. as a folder")
    return PREFIX + "/".join([bucket, *parts])


def _key(place: str) -> str:
    """"bucket/folder", as pyarrow wants it."""
    return place[len(PREFIX):]


def bucket(place: str) -> str:
    """The bucket's name."""
    return _key(place).split("/")[0]


# ---------------------------------------------------------------- login

@lru_cache(maxsize=32)
def _region(name: str) -> str:
    """The region an AWS bucket is in."""
    from pyarrow.fs import resolve_s3_region

    return resolve_s3_region(name)


def login(place: str) -> dict[str, str]:
    """config.s3_login() with the region filled in."""
    from .config import s3_login

    found = dict(s3_login())
    if not found.get("region"):
        with _readable_errors(place):
            found["region"] = "us-east-1" if found.get("endpoint") else _region(bucket(place))
    return found


def _endpoint(found: dict[str, str]) -> tuple[str, str]:
    """(http or https, host:port) of a service that isn't AWS."""
    scheme, _, host = found["endpoint"].rpartition("://")
    return scheme or "https", host.rstrip("/")


@lru_cache(maxsize=8)
def _client(items: tuple):
    """One pyarrow client per login."""
    from pyarrow.fs import S3FileSystem

    found = dict(items)
    where = {}
    if found.get("endpoint"):
        where["scheme"], where["endpoint_override"] = _endpoint(found)
    return S3FileSystem(access_key=found.get("access_key_id"), secret_key=found.get("secret_access_key"),
                        session_token=found.get("session_token"), region=found["region"],
                        connect_timeout=10, request_timeout=60, **where)


def filesystem(place: str):
    """The pyarrow filesystem to read and write a place with."""
    return _client(tuple(sorted(login(place).items())))


def attach(con, place: str) -> None:
    """Let a DuckDB connection read this bucket, for as long as the connection lives."""
    load_extension(con, "httpfs")
    found, name = login(place), bucket(place)
    options = {"REGION": found["region"], "SCOPE": f"{PREFIX}{name}/"}
    if found.get("access_key_id"):
        options |= {"KEY_ID": found["access_key_id"], "SECRET": found["secret_access_key"]}
        if found.get("session_token"):
            options["SESSION_TOKEN"] = found["session_token"]
    else:
        load_extension(con, "aws")
        options["PROVIDER"] = "credential_chain"
    if found.get("endpoint"):
        scheme, host = _endpoint(found)
        options |= {"ENDPOINT": host, "URL_STYLE": "path", "USE_SSL": "true" if scheme == "https" else "false"}
    text = ", ".join("{} '{}'".format(k, v.replace("'", "''")) for k, v in options.items())
    con.execute(f'CREATE OR REPLACE TEMPORARY SECRET "pg2lake s3 {name}" (TYPE s3, {text})')


def lance_options(place: str) -> dict[str, str]:
    """The login as Lance's own S3 client wants it."""
    found = login(place)
    out = {k: found[k] for k in ("access_key_id", "secret_access_key", "session_token", "region") if found.get(k)}
    if found.get("endpoint"):
        scheme, host = _endpoint(found)
        out |= {"endpoint": f"{scheme}://{host}", "allow_http": str(scheme == "http").lower(),
                "virtual_hosted_style_request": "false"}
    return out


@contextmanager
def _readable_errors(place: str):
    """Turn a refusal by S3 into one sentence."""
    try:
        yield
    except OSError as e:
        code = re.search(r"AWS Error (\w+)", str(e))
        why = REASONS.get(code[1]) if code else None
        raise ValueError(f"Can't use {place}: {why or str(e).splitlines()[0][:300]}") from None


# ---------------------------------------------------------------- files

def files(place: str) -> dict[str, int]:
    """{path below `place`: bytes} of every file there; {} if there are none."""
    from pyarrow.fs import FileSelector, FileType

    root = _key(place)
    with _readable_errors(place):
        found = filesystem(place).get_file_info(FileSelector(root, recursive=True, allow_not_found=True))
    return {f.path[len(root) + 1:]: f.size for f in found if f.type == FileType.File}


def read(place: str) -> bytes:
    """A whole file."""
    with _readable_errors(place), filesystem(place).open_input_stream(_key(place)) as f:
        return f.read()


def check_writable(place: str) -> None:
    """Prove that files can be listed, written and deleted there, before any table is read."""
    from pyarrow.fs import FileSelector

    fs, probe = filesystem(place), f"{_key(place)}/.pg2lake-check"
    with _readable_errors(place):
        fs.get_file_info(FileSelector(bucket(place)))          # a missing bucket is an error, never created
        with fs.open_output_stream(probe) as f:
            f.write(b"pg2lake checks that it can write here")
        fs.delete_file(probe)


def _each(action, items: list) -> None:
    """Run action(item) for all items, several at once. Waits for all, then raises the first error."""
    with ThreadPoolExecutor(PARALLEL) as pool:
        for job in [pool.submit(action, i) for i in items]:
            job.result()


def upload(folder: Path, names: list[str], place: str) -> None:
    """Send files of a local folder to `place`, under the same names."""
    fs = filesystem(place)

    def send(name: str) -> None:
        """One file, in pieces."""
        with open(folder / name, "rb") as source, fs.open_output_stream(f"{_key(place)}/{name}") as target:
            while piece := source.read(BUFFER):
                target.write(piece)

    with _readable_errors(place):
        _each(send, names)


def copy(source: str, target: str, names: dict[str, str]) -> None:
    """Copy files inside S3: {name below `source`: name below `target`}. Nothing passes through this computer."""
    fs = filesystem(target)
    with _readable_errors(target):
        _each(lambda pair: fs.copy_file(f"{_key(source)}/{pair[0]}", f"{_key(target)}/{pair[1]}"), list(names.items()))


def delete(place: str, names) -> None:
    """Delete these files below `place`."""
    fs = filesystem(place)
    with _readable_errors(place):
        _each(lambda name: fs.delete_file(f"{_key(place)}/{name}"), list(names))
