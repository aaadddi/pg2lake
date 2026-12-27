"""The settings file, pg2lake.toml: the source database, the folders, the S3 login and the Spark address.

  path    where it is: PG2LAKE_CONFIG, else pg2lake.toml in the folder pg2lake was started in
  load    its settings, checked: a mistyped name is an error, not ignored
  create  a new one from the template (pg2lake.example.toml), readable by its owner only
  save_s3 change settings under [s3], leaving every other line as it is

config.py decides how it combines with options and environment variables. Errors name the file and the setting,
never a value, because it may be a password.
"""

import json
import os
import tempfile
import tomllib
from pathlib import Path

NAME = "pg2lake.toml"
SETTINGS = {"source": ("kind", "url", "password", "schema"),
            "folders": ("home", "out", "warehouse"),
            "s3": ("profile", "access_key_id", "secret_access_key", "session_token", "region", "endpoint"),
            "engines": ("spark_url",)}


def path(start: str | Path) -> Path:
    """Where the settings file is, or would be."""
    return Path(start) / Path(os.environ.get("PG2LAKE_CONFIG") or NAME).expanduser()


def load(start: str | Path) -> dict[str, dict[str, str]]:
    """{"source": {...}, "folders": {...}, ...} with the settings that are filled in. Folders are absolute.
    All empty without a file, unless PG2LAKE_CONFIG names one."""
    file = path(start)
    if not file.exists() and not os.environ.get("PG2LAKE_CONFIG"):
        return {section: {} for section in SETTINGS}
    try:
        found = tomllib.loads(file.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise ValueError(f"PG2LAKE_CONFIG names a file that doesn't exist: {file}") from None
    except (OSError, UnicodeDecodeError) as e:
        raise ValueError(f"{file} can't be read ({type(e).__name__})") from None
    except tomllib.TOMLDecodeError as e:
        raise ValueError(f"{file} is not valid TOML: {e}. Put text in quotes, and in single quotes if it has a \\") from None
    _check(file, found)
    out = {section: {k: v for k, v in found.get(section, {}).items() if v} for section in SETTINGS}
    if out["source"].get("password") and not out["source"].get("url"):
        raise ValueError(f"{file} has a password but no url under [source]")
    out["folders"] = {k: str(file.parent / Path(v).expanduser()) for k, v in out["folders"].items()}
    return out


def _check(file: Path, found: dict) -> None:
    """Refuse sections and settings that don't exist, and values that aren't text."""
    for section, values in found.items():
        if section not in SETTINGS or not isinstance(values, dict):
            raise ValueError(f"{file}: unknown section or setting {section!r}. Sections: {', '.join(SETTINGS)}")
        for name, value in values.items():
            if name not in SETTINGS[section]:
                raise ValueError(f"{file}: unknown setting {name!r} in [{section}]. "
                                 f"It can have: {', '.join(SETTINGS[section])}")
            if not isinstance(value, str):
                raise ValueError(f"{file}: {name} in [{section}] must be text in quotes")


def create(start: str | Path) -> Path:
    """Write the template to path(start). Never replaces a file."""
    file = path(start)
    template = Path(__file__).with_name("pg2lake.example.toml").read_text(encoding="utf-8")
    try:
        handle = os.open(file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        raise ValueError(f"{file} already exists") from None
    with open(handle, "w", encoding="utf-8") as f:
        f.write(template)
    return file


def save_s3(start: str | Path, values: dict[str, str]) -> Path:
    """Change settings under [s3]; an empty value removes one. Makes the file if there is none. Comments and all other
    settings stay, and afterwards only the owner can read the file."""
    file = path(start)
    if not file.exists():
        create(start)
    before = load(start)["s3"]
    file = file.resolve()                                  # a link stays a link
    text = _with_s3(file.read_text(encoding="utf-8"), values)
    wanted = {k: v for k, v in (before | values).items() if v}
    try:
        written = {k: v for k, v in tomllib.loads(text).get("s3", {}).items() if v}
    except tomllib.TOMLDecodeError:
        written = None
    if written != wanted:                                  # an unusual way of writing it, such as s3.region = "..."
        raise ValueError(f"{file} can't be changed automatically. Write the login under [s3] yourself")
    handle, new = tempfile.mkstemp(dir=file.parent, prefix=f".{file.name}.")          # readable by the owner only
    try:
        with open(handle, "w", encoding="utf-8") as f:
            f.write(text)
        os.replace(new, file)
    except BaseException:
        os.unlink(new)
        raise
    return file


def _with_s3(text: str, values: dict[str, str]) -> str:
    """The file's text with these settings under [s3]."""
    out, inside, placed = [], False, False
    new = [f"{k} = {json.dumps(v)}" for k, v in values.items() if v]
    for line in text.splitlines():
        if line.lstrip().startswith("["):
            inside = line.split("#")[0].strip() == "[s3]"
            out.append(line)
            if inside:
                out, placed = out + new, True
        elif not (inside and line.split("=")[0].strip() in values):
            out.append(line)
    return "\n".join(out if placed else [*out, "", "[s3]", *new]) + "\n"


def others_can_read(file: Path) -> bool:
    """Whether other users of this computer can read the file (always False on Windows)."""
    return os.name == "posix" and bool(file.stat().st_mode & 0o077)
