"""Which S3 login pg2lake uses, and choosing another. The interface and `pg2lake s3 login` both work through this, so
a login chosen in one is used by the other, and by scheduled replication.

The choice is kept in pg2lake.toml: the name of an AWS login on this computer (see aws_logins.py), or an access key.
"""

import os
from pathlib import Path

from ..connection import config, config_file
from . import s3


def from_environment() -> bool:
    """Whether AWS_ACCESS_KEY_ID is set. It wins over everything that is saved."""
    return bool(os.environ.get("AWS_ACCESS_KEY_ID"))


def saved_in() -> Path:
    """The settings file."""
    return config_file.path(config._START_DIR)


def saved_aws_login() -> str:
    """The AWS login chosen in the settings file; empty if there is none."""
    return config_file.load(config._START_DIR)["s3"].get("profile", "")


def in_use() -> str:
    """The login used now, in words and without secrets; empty if none was found. ValueError if the chosen one doesn't
    work. Doesn't ask S3 whether it accepts the login."""
    login = config.s3_login()
    if not s3.has_keys():
        return ""
    if from_environment():
        return "the access key in AWS_ACCESS_KEY_ID"
    if login.get("access_key_id"):
        return f"access key ending in {login['access_key_id'][-4:]}"
    return f"AWS login {login.get('profile') or os.environ.get('AWS_PROFILE') or 'default'!r}"


def use_aws(name: str) -> None:
    """Use an AWS login of this computer from now on."""
    _save({"profile": name, "region": "", "endpoint": ""})


def use_key(key_id: str, secret: str, endpoint: str = "") -> None:
    """Use an access key from now on, of AWS or of the service at `endpoint`."""
    if not (key_id and secret):
        raise ValueError("Enter both the access key ID and the secret access key")
    same_service = endpoint == config_file.load(config._START_DIR)["s3"].get("endpoint", "")
    _save({"access_key_id": key_id, "secret_access_key": secret, "session_token": "", "profile": "", "endpoint": endpoint}
          | ({} if same_service else {"region": ""}))


def _save(values: dict[str, str]) -> None:
    """Write the choice, and forget what the earlier login gave."""
    config_file.save_s3(config._START_DIR, values)
    s3.forget_login()
