"""The AWS logins ("profiles") on this computer, and signing in to one through the browser.

  found      their names, read from ~/.aws without AWS's command line tool
  file_keys  an access key written in ~/.aws, for computers without the tool
  command    `aws login` (or `aws sso login`) for one of them
  SignIn     that command, running for the interface; it opens the browser of this computer

pg2lake never sees the AWS password: the tool does the sign-in and keeps the result.
"""

import configparser
import os
import shutil
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path

NEW_LOGIN = "pg2lake"            # the name of a login made here, so that nobody's default login changes
FALLBACK_REGION = "us-east-1"    # `aws login` asks on the terminal for a region if the profile has none


@dataclass(frozen=True)
class AwsLogin:
    """One profile. `browser` is the tool's command that renews it in the browser; empty for access keys and roles."""
    name: str
    browser: tuple[str, ...] = ()
    region: str = ""


def _read(variable: str, usual: str) -> configparser.RawConfigParser:
    """One of AWS's two files; empty if it is missing or can't be read."""
    parser = configparser.RawConfigParser(strict=False, default_section="\0")      # [default] is a profile like any other
    try:
        parser.read(Path(os.environ.get(variable) or usual).expanduser(), encoding="utf-8")
    except (configparser.Error, UnicodeDecodeError, OSError):
        pass
    return parser


def _credentials() -> configparser.RawConfigParser:
    """The file with access keys."""
    return _read("AWS_SHARED_CREDENTIALS_FILE", "~/.aws/credentials")


def found() -> list[AwsLogin]:
    """Every profile on this computer, by name, with the default one first."""
    config = _read("AWS_CONFIG_FILE", "~/.aws/config")
    logins = {name: AwsLogin(name) for name in _credentials().sections()}
    for section in config.sections():
        kind, _, name = section.partition(" ")
        if section != "default" and kind != "profile":          # such as [sso-session x]
            continue
        name = name.strip().strip("\"'") or "default"
        values = config[section]
        browser = ("login",) if "login_session" in values else ("sso", "login") if {"sso_session", "sso_start_url"} & set(values) else ()
        logins[name] = AwsLogin(name, browser, values.get("region", ""))
    return sorted(logins.values(), key=lambda login: (login.name != "default", login.name.lower()))


def file_keys(name: str) -> dict[str, str]:
    """The access key written in ~/.aws/credentials for this profile; {} if there is none."""
    parser = _credentials()
    values = parser[name] if parser.has_section(name) else {}
    if not (values.get("aws_access_key_id") and values.get("aws_secret_access_key")):
        return {}
    keys = {k: values.get(f"aws_{k}", "") for k in ("access_key_id", "secret_access_key", "session_token")}
    return {k: v for k, v in keys.items() if v}


def has_tool() -> bool:
    """Whether AWS's command line tool is installed."""
    return bool(shutil.which("aws"))


def command(login: AwsLogin) -> list[str]:
    """What signs in to this login in the browser."""
    region = () if login.region else ("--region", FALLBACK_REGION)
    return ["aws", *(login.browser or ("login",)), "--profile", login.name, *region]


class SignIn:
    """A sign-in that is waiting for the user in the browser. Call end() if nobody waits for it any more."""

    def __init__(self, login: AwsLogin):
        self._output = tempfile.TemporaryFile("w+", encoding="utf-8", errors="replace")
        # Without a terminal the tool can't ask questions: it stops with an error instead of waiting for an answer.
        self._process = subprocess.Popen(command(login), stdin=subprocess.DEVNULL, stdout=self._output, stderr=subprocess.STDOUT)

    def waiting(self) -> bool:
        """Whether the user hasn't finished yet."""
        return self._process.poll() is None

    def problem(self) -> str:
        """Why it failed, in the tool's words; empty if it worked."""
        if self._process.poll() == 0:
            return ""
        self._output.seek(0)
        lines = [line.strip() for line in self._output.read().splitlines() if line.strip()]
        return lines[-1][:300] if lines else "the sign-in was stopped"

    def end(self) -> None:
        """Stop waiting, and free the port the browser would answer to."""
        if self.waiting():
            self._process.terminate()
            try:
                self._process.wait(5)
            except subprocess.TimeoutExpired:
                self._process.kill()
        self._output.close()
