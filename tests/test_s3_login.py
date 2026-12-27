"""Choosing the S3 login: what is saved in pg2lake.toml, the command line, and the interface.

No server is needed. AWS's command line tool is a small script here, so no real login is read or changed.
"""

import os
import tomllib

import pytest
from streamlit.testing.v1 import AppTest

from pg2lake.cli import main as cli
from pg2lake.connection import config, config_file
from pg2lake.storage import aws_logins, folders, s3, s3_login

CONFIG = """[default]
region = eu-west-1
[profile work]
sso_session = corp
s3 =
  max_concurrent_requests = 20
[profile me]
login_session = arn:aws:iam::1:user/me
[profile robot]
role_arn = arn:aws:iam::1:role/x
[sso-session corp]
sso_start_url = https://example.com
"""


@pytest.fixture(autouse=True)
def computer(tmp_path, monkeypatch):
    """A folder to start pg2lake in, with AWS files and an AWS tool of its own. In `signed_in` are the working logins; the
    tool writes what it was asked to `calls`, and signs in to any login except "refused"."""
    for k in list(os.environ):
        if k.startswith("AWS_"):
            monkeypatch.delenv(k)
    monkeypatch.delenv("PG2LAKE_CONFIG", raising=False)
    monkeypatch.setattr(config, "_START_DIR", str(tmp_path))
    monkeypatch.setattr(s3, "_asked", {})
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "aws-config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "aws-credentials"))
    (tmp_path / "aws-config").write_text(CONFIG)
    (tmp_path / "signed_in").mkdir()
    tool = tmp_path / "bin" / "aws"
    tool.parent.mkdir()
    tool.write_text(f"""#!/bin/sh
echo "$@" >> {tmp_path}/calls
name=default; action="$1 $2"
while [ $# -gt 0 ]; do [ "$1" = --profile ] && name="$2"; shift; done
if [ "$action" = "configure export-credentials" ]; then
  [ -e "{tmp_path}/signed_in/$name" ] || exit 1
  echo '{{"AccessKeyId": "key-of-'$name'", "SecretAccessKey": "s", "SessionToken": "t"}}'
elif [ "$name" = refused ]; then echo "The sign-in was refused"; exit 1
else touch "{tmp_path}/signed_in/$name"; fi
""")
    tool.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tool.parent}:/usr/bin:/bin")
    return tmp_path


def saved(folder) -> dict:
    """[s3] in the settings file."""
    return tomllib.loads((folder / "pg2lake.toml").read_text())["s3"]


def run(capsys, *args) -> tuple[int, str]:
    """(exit code, everything printed) of a command."""
    try:
        cli.main(["s3", *args])
        code = 0
    except SystemExit as e:
        code = e.code
    shown = capsys.readouterr()
    return code, shown.out + shown.err


def answers(monkeypatch, *lines):
    """Type these at the prompts of a terminal."""
    waiting = list(lines)
    monkeypatch.setattr("sys.stdin.isatty", lambda: True)
    monkeypatch.setattr("builtins.input", lambda *_: waiting.pop(0))
    monkeypatch.setattr("getpass.getpass", lambda *_: waiting.pop(0))


# ---------------------------------------------------------------- what is on the computer, and the file

def test_logins_on_this_computer(computer, monkeypatch):
    (computer / "aws-credentials").write_text("[keys]\naws_access_key_id = a\naws_secret_access_key = b%c\n")
    found = {x.name: x for x in aws_logins.found()}
    assert list(found) == ["default", "keys", "me", "robot", "work"]
    assert found["me"].browser == ("login",) and found["work"].browser == ("sso", "login")
    assert not found["default"].browser and not found["robot"].browser and not found["keys"].browser
    assert aws_logins.command(found["me"])[-2:] == ["--region", "us-east-1"]         # else the tool asks for one
    monkeypatch.setenv("PATH", "/nowhere")                                           # keys in the file need no tool
    s3_login.use_aws("keys")
    assert s3._keys() == {"access_key_id": "a", "secret_access_key": "b%c"}
    (computer / "aws-config").write_text("not an ini file")
    assert [x.name for x in aws_logins.found()] == ["keys"]


def test_saving_keeps_the_rest_of_the_file(computer):
    file = computer / "pg2lake.toml"
    file.write_text('# mine\n[source]\nurl = "x"  # keep\n\n[s3]  # the lake\nregion="eu"\nprofile = "old"\n# note\n[engines]\n')
    file.chmod(0o644)
    text = file.read_text()
    config_file.save_s3(computer, {"profile": "", "access_key_id": "a", "secret_access_key": "q\"\\'é#"})
    assert saved(computer) == {"region": "eu", "access_key_id": "a", "secret_access_key": "q\"\\'é#"}
    assert file.stat().st_mode & 0o777 == 0o600
    left = [x for x in file.read_text().splitlines() if not x.startswith(("access_key_id", "secret_access_key"))]
    assert left == [x for x in text.splitlines() if x != 'profile = "old"']
    file.write_text('[source]\nkind = "mysql"')                                       # no [s3] yet
    config_file.save_s3(computer, {"profile": "me"})
    assert tomllib.loads(file.read_text()) == {"source": {"kind": "mysql"}, "s3": {"profile": "me"}}
    odd = 's3.profile = "x"\n'
    file.write_text(odd)
    with pytest.raises(ValueError, match="yourself"):
        config_file.save_s3(computer, {"profile": "me"})
    assert file.read_text() == odd and not list(computer.glob(".pg2lake*"))


def test_a_chosen_login_is_never_replaced_by_another(computer):
    (computer / "signed_in" / "default").touch()
    assert s3_login.in_use() == "AWS login 'default'"
    s3_login.use_aws("me")
    with pytest.raises(ValueError, match="'me' has ended.*pg2lake s3 login"):
        s3._keys()
    assert s3.login_name() == "" and "has ended" in s3.explain(s3.S3Error("The AWS login 'me' has ended"))
    s3.forget_login()
    (computer / "signed_in" / "me").touch()
    assert s3.login_name() == "key-of-me" and s3_login.in_use() == "AWS login 'me'"


def test_changing_the_kind_of_login(computer, monkeypatch):
    s3_login.use_key("AKIA1234", "secret", "http://minio:9000")
    assert config.s3_login() == {"access_key_id": "AKIA1234", "secret_access_key": "secret", "endpoint": "http://minio:9000"}
    s3_login.use_aws("me")                               # AWS: not at the other service's address
    assert config.s3_login() == {"profile": "me"}
    s3_login.use_key("AKIA5678", "secret")
    assert config.s3_login()["access_key_id"] == "AKIA5678" and "profile" not in config.s3_login()
    assert s3_login.in_use() == "access key ending in 5678"
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "env")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "env")
    assert s3_login.in_use() == "the access key in AWS_ACCESS_KEY_ID"


def test_a_bucket_without_s3_in_front():
    assert s3.typed(" my-bucket /a/b ") == "s3://my-bucket/a/b" and s3.typed("S3://b") == "S3://b" and s3.typed(" ") == ""
    with pytest.raises(ValueError, match="or s3://bucket/folder"):
        folders.resolve_folder(None, "my-bucket/a", None)


# ---------------------------------------------------------------- command line

def test_command_line_with_options(computer, capsys):
    code, text = run(capsys, "status")
    assert code == 2 and "pg2lake s3 login" in text
    code, text = run(capsys, "login")
    assert code == 2 and "--access-key" in text and not (computer / "pg2lake.toml").exists()       # no terminal: no question
    code, text = run(capsys, "login", "--profile", "nope")
    assert code == 2 and "found: default, me, robot, work" in text
    code, text = run(capsys, "login", "--profile", "me")
    assert code == 2 and "has ended" in text and not (computer / "pg2lake.toml").exists()
    code, text = run(capsys, "login", "--profile", "refused", "--browser")
    assert code == 2 and "didn't sign in" in text and not (computer / "pg2lake.toml").exists()
    code, text = run(capsys, "login", "--browser", "--profile", "me")
    assert code == 0 and "AWS login 'me'" in text and saved(computer) == {"profile": "me"}
    code, text = run(capsys, "login", "--browser")
    assert code == 0 and saved(computer) == {"profile": "pg2lake"}
    for wrong in (["--access-key", "--profile", "me"], ["--endpoint", "http://x"]):
        assert run(capsys, "login", *wrong)[0] == 2


def test_command_line_with_questions(computer, capsys, monkeypatch):
    answers(monkeypatch, "2")                                       # me: has ended, so it signs in first
    code, text = run(capsys, "login")
    assert code == 0 and "sign in again" in text and saved(computer) == {"profile": "me"}
    assert "login --profile me --region us-east-1" in (computer / "calls").read_text()
    answers(monkeypatch, "6", "AKIA1234", "very-secret")
    code, text = run(capsys, "login")
    assert code == 0 and "very-secret" not in text and "ending in 1234" in text
    assert saved(computer) == {"access_key_id": "AKIA1234", "secret_access_key": "very-secret"}
    answers(monkeypatch, "9")
    assert run(capsys, "login")[0] == 2
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "env")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "env")
    assert "wins over it" in run(capsys, "login", "--browser")[1]


# ---------------------------------------------------------------- interface

def page() -> AppTest:
    """Only the S3 login."""
    def script():
        from pg2lake.ui.parts.s3_login import s3_login

        s3_login("x")

    at = AppTest.from_function(script, default_timeout=20).run()
    assert not at.exception
    return at


def press(at: AppTest, label: str) -> AppTest:
    """Click a button."""
    next(b for b in at.button if b.label == label).click().run()
    assert not at.exception
    return at


def test_choosing_in_the_interface(computer):
    at = page()
    assert at.selectbox[0].options == ["default", "me", "robot", "work"]
    at.selectbox[0].select("me").run()
    press(at, "Sign in again")                                      # signs in, and uses it
    assert not at.error and saved(computer) == {"profile": "me"}
    assert at.markdown[0].value == "**S3 login:** AWS login 'me'"

    (computer / "signed_in" / "me").unlink()                        # it ends
    s3.forget_login()
    at = page()
    assert "has ended" in at.caption[0].value and at.selectbox[0].value == "me"

    at.radio[0].set_value("An access key").run()
    press(at, "Save")
    assert "Enter both" in at.error[0].value
    at.text_input[0].input("AKIA1234")
    at.text_input[1].input("very-secret")
    press(at, "Save")
    assert saved(computer) == {"access_key_id": "AKIA1234", "secret_access_key": "very-secret"}
    assert "ending in 1234" in at.markdown[0].value
    assert "very-secret" not in str([at.session_state[k] for k in ("x_id", "x_secret", "x_endpoint") if k in at.session_state])


def test_first_login_in_the_interface(computer, monkeypatch):
    (computer / "aws-config").unlink()
    at = press(page(), "Sign in with AWS")
    assert not at.error and saved(computer) == {"profile": "pg2lake"}
    (computer / "pg2lake.toml").unlink()
    s3.forget_login()
    monkeypatch.setattr(aws_logins, "NEW_LOGIN", "refused")
    at = press(page(), "Sign in with AWS")
    assert "The sign-in was refused" in at.error[0].value and not (computer / "pg2lake.toml").exists()
    monkeypatch.setenv("PATH", "/nowhere")
    assert "command line tool" in " ".join(c.value for c in page().caption)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "env")
    at = page()
    assert "AWS_ACCESS_KEY_ID" in at.caption[0].value and not at.button


def test_a_half_filled_key_can_be_repaired_in_the_interface(computer):
    (computer / "pg2lake.toml").write_text('[s3]\naccess_key_id = "a"\n')
    (computer / "signed_in" / "me").touch()
    at = page()
    assert "needs both" in at.caption[0].value
    at.selectbox[0].select("me").run()
    press(at, "Use this login")
    assert at.markdown[0].value == "**S3 login:** AWS login 'me'"
