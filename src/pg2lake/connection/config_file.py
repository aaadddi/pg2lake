"""The settings file, pg2lake.toml: the source database, the folders, the S3 login and the Spark address.

  path    where it is: PG2LAKE_CONFIG, else pg2lake.toml in the folder pg2lake was started in
  load    its settings, checked: a mistyped name is an error, not ignored
  create  a new one from the template (pg2lake.example.toml), readable by its owner only

config.py decides how it combines with options and environment variables. Errors name the file and the setting,
never a value, because it may be a password.
"""

import os
import tomllib
from pathlib import Path

NAME = "pg2lake.toml"
SETTINGS = {"source": ("kind", "url", "password", "schema"),
            "folders": ("home", "out", "warehouse"),
            "s3": ("access_key_id", "secret_access_key", "session_token", "region", "endpoint"),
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


def others_can_read(file: Path) -> bool:
    """Whether other users of this computer can read the file (always False on Windows)."""
    return os.name == "posix" and bool(file.stat().st_mode & 0o077)
