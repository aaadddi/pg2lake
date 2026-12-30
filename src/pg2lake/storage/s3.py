"""Amazon S3, and services that work like it (MinIO, Cloudflare R2, ...): files in a bucket.

A place is written "s3://bucket/folder". pyarrow's S3 client does the work here; DuckDB reads with its own
(`attach`). Both use the same login: config.s3_login(), or whatever AWS's own tools would find.
Every function raises ValueError with a readable reason if S3 refuses.
"""

import json
import os
import re
import shutil
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime
from functools import lru_cache
from pathlib import Path

from ..connection.duck import load_extension
from ..copies.catalog import is_s3
from . import aws_logins
from .folders import UNSAFE_CHARACTERS

PREFIX = "s3://"
PARALLEL = 8                 # files sent at the same time
BUFFER = 8 * 1024 * 1024
SIGN_IN = "Sign in where the interface shows the S3 login, or with `pg2lake s3 login`"
REASONS = {
    "NO_SUCH_BUCKET": "the bucket doesn't exist",
    "ACCESS_DENIED": "access denied: the login needs to list, read, write and delete files there",
    "INVALID_ACCESS_KEY_ID": "S3 doesn't know this access key",
    "SIGNATURE_DOES_NOT_MATCH": "the secret key is wrong",
    "EXPIRED_TOKEN": "the login has expired",
    "NETWORK_CONNECTION": "the server doesn't answer",
}


def typed(text: str) -> str:
    """What was typed where only a place in S3 makes sense: "bucket/folder" is enough. clean() checks it."""
    text = text.strip()
    if not text or is_s3(text):
        return text
    name, slash, folder = text.partition("/")
    return f"{PREFIX}{name.strip()}{slash}{folder}"


def clean(text: str) -> str:
    """The place a user typed as "s3://bucket/folder", or ValueError. Doesn't connect."""
    bucket, _, folder = text.strip()[len(PREFIX):].partition("/")
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise ValueError("That isn't a bucket name. Use s3://bucket/folder, without the login")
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


_asked: dict[tuple, tuple[float, dict]] = {}     # which AWS login -> (when to ask again, its keys)
_asking = threading.Lock()


def _aws_tool_login(profile: str = "") -> dict[str, str]:
    """The keys AWS's command line tool is signed in with, to its own choice of login or to `profile`; {} without the
    tool or a login.

    Other S3 clients can't read every kind of login the tool has, such as the one `aws login` makes. Its keys can last
    only 15 minutes, so they are asked for again shortly before they end."""
    which = profile, *(os.environ.get(k, "") for k in ("AWS_PROFILE", "AWS_CONFIG_FILE", "AWS_SHARED_CREDENTIALS_FILE", "PATH"))
    with _asking:
        until, found = _asked.get(which, (0, {}))
        if time.time() < until:
            return found
        found, until, tool = {}, time.time() + 20, shutil.which("aws")
        if tool:
            try:
                out = subprocess.run([tool, "configure", "export-credentials", "--format", "process",
                                      *(("--profile", profile) if profile else ())],
                                     capture_output=True, text=True, timeout=30)
                keys = json.loads(out.stdout) if out.returncode == 0 else {}
                if keys:
                    found = {"access_key_id": keys["AccessKeyId"], "secret_access_key": keys["SecretAccessKey"]}
                    if keys.get("SessionToken"):
                        found["session_token"] = keys["SessionToken"]
                    ends = datetime.fromisoformat(keys["Expiration"]).timestamp() if keys.get("Expiration") else time.time() + 420
                    until = max(until, ends - 120)
            except (OSError, subprocess.SubprocessError, ValueError, KeyError):
                found = {}
        _asked[which] = until, found
        return found


def _keys() -> dict[str, str]:
    """config.s3_login(), with the AWS tool's keys if it has none. S3Error if a chosen AWS login doesn't work: another
    one that happens to be there must not be used instead."""
    from ..connection.config import s3_login

    found = dict(s3_login())
    if found.get("access_key_id"):
        return found
    profile = found.pop("profile", "")
    keys = _profile_keys(profile) if profile else _aws_tool_login()
    if profile and not keys:
        raise S3Error(f"The AWS login {profile!r} has ended or can't be used. {SIGN_IN}")
    return found | keys


def _profile_keys(name: str) -> dict[str, str]:
    """The keys of one AWS login of this computer; {} if it has ended or doesn't exist."""
    return _aws_tool_login(name) or aws_logins.file_keys(name)


def works(name: str) -> bool:
    """Whether this AWS login gives keys now."""
    return bool(_profile_keys(name))


def has_keys() -> bool:
    """Whether there is a login to use. S3Error if one was chosen that doesn't work. A machine's role isn't noticed."""
    return bool(_keys().get("access_key_id"))


def login_name() -> str:
    """Differs once the login has changed: whatever was opened with the earlier one must be opened again."""
    try:
        return _keys().get("access_key_id", "")
    except ValueError:                   # it doesn't work now; whoever uses it gets the reason
        return ""


def forget_login() -> None:
    """Ask AWS's tool again at the next use: the user has just signed in or chosen another login."""
    with _asking:
        _asked.clear()


def login(place: str) -> dict[str, str]:
    """_keys() with the region filled in."""
    found = _keys()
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


class S3Error(ValueError):
    """S3 refused or can't be reached; the message says why."""


def _reason(error: OSError) -> str:
    """Why S3 refused, as part of a sentence."""
    text = str(error)
    code = re.search(r"AWS Error (\w+)", text)
    if re.search(r"Bucket '.*' not found", text):
        return REASONS["NO_SUCH_BUCKET"]
    if "ExpiredToken" in text:
        return REASONS["EXPIRED_TOKEN"]
    if code and code[1] == "ACCESS_DENIED" and not login_name():
        return "no S3 login was found, or it has ended. " + SIGN_IN
    return (REASONS.get(code[1]) if code else None) or text.splitlines()[0][:300]


@contextmanager
def _readable_errors(place: str):
    """Turn a refusal by S3 into one sentence."""
    try:
        yield
    except OSError as e:
        raise S3Error(f"Can't use {place}: {_reason(e)}") from None


def explain(error: BaseException | None) -> str | None:
    """The reason if an error, from any of the libraries that use S3, means S3 refused or can't be reached. None for
    every other error."""
    import duckdb

    while error is not None:
        if isinstance(error, S3Error):
            return str(error)
        if isinstance(error, OSError) and "AWS Error" in str(error):
            return f"Can't use S3: {_reason(error)}"
        if isinstance(error, duckdb.IOException) and re.search(r"HTTP|s3://", str(error)):
            return f"Can't read from S3: {str(error).splitlines()[0][:300]}"
        error = error.__cause__
    return None


# ---------------------------------------------------------------- files

def files(place: str) -> dict[str, int]:
    """{path below `place`: bytes} of every file there; {} if there are none."""
    from pyarrow.fs import FileSelector, FileType

    root = _key(place)
    with _readable_errors(place):
        found = filesystem(place).get_file_info(FileSelector(root, recursive=True, allow_not_found=True))
    return {f.path[len(root) + 1:]: f.size for f in found if f.type == FileType.File}


def exists(place: str) -> bool:
    """Whether there is a file at this address."""
    from pyarrow.fs import FileType

    with _readable_errors(place):
        return filesystem(place).get_file_info(_key(place)).type == FileType.File


def read(place: str) -> bytes:
    """A whole file."""
    with _readable_errors(place), filesystem(place).open_input_stream(_key(place)) as f:
        return f.read()


def write(place: str, content: bytes) -> None:
    """Write one small file."""
    with _readable_errors(place), filesystem(place).open_output_stream(_key(place)) as f:
        f.write(content)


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
    def send(name: str) -> None:
        """One file, in pieces."""
        with open(folder / name, "rb") as source, filesystem(place).open_output_stream(f"{_key(place)}/{name}") as target:
            while piece := source.read(BUFFER):
                target.write(piece)

    with _readable_errors(place):
        _each(send, names)


def download(place: str, name: str, path: Path) -> None:
    """Fetch the file `name` below `place`, in pieces."""
    with (_readable_errors(place), filesystem(place).open_input_stream(f"{_key(place)}/{name}") as source,
          open(path, "wb") as target):
        while piece := source.read(BUFFER):
            target.write(piece)


def copy(source: str, target: str, names: dict[str, str]) -> None:
    """Copy files inside S3: {name below `source`: name below `target`}. Nothing passes through this computer."""
    with _readable_errors(target):
        _each(lambda pair: filesystem(target).copy_file(f"{_key(source)}/{pair[0]}", f"{_key(target)}/{pair[1]}"), list(names.items()))


def delete(place: str, names) -> None:
    """Delete these files below `place`."""
    with _readable_errors(place):
        _each(lambda name: filesystem(place).delete_file(f"{_key(place)}/{name}"), list(names))


def delete_folder(place: str) -> None:
    """Delete everything below `place`. Only for folders pg2lake made. Deleting file by file isn't enough: pyarrow then
    leaves an empty "folder/" entry, which AWS shows as a 0-byte file."""
    from pyarrow.fs import FileType

    fs = filesystem(place)
    with _readable_errors(place):
        if fs.get_file_info(_key(place)).type == FileType.Directory:
            fs.delete_dir(_key(place))
