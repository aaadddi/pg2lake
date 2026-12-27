"""The S3 login on every page that uses S3: which one is in use, and choosing or renewing it.

The choice is saved in pg2lake.toml, where the command line and the background schedule find it too. An access key is
only ever written there, never kept in the page. `pg2lake s3 login` does the same on the command line.
"""

import re
import time

import streamlit as st

from ...connection.config import Settings
from ...storage import aws_logins, s3, s3_login as chosen_login
from ...storage.aws_logins import AwsLogin
from .utils import show_error

VERSION_KEY = "s3_login_version"
SIGN_IN_LIMIT_S = 300
AWS, KEY = "An AWS login on this computer", "An access key"


def version() -> tuple[int, str]:
    """Differs once the login has changed. For results that must be asked again with a new one."""
    return st.session_state.get(VERSION_KEY, 0), s3.login_name()


def s3_login(key: str) -> None:
    """Say which login is used, with a way to change it; without a working one, ask for it."""
    if chosen_login.from_environment():
        st.caption("S3 login: the access key in `AWS_ACCESS_KEY_ID`, set where pg2lake was started.")
        return
    try:
        with st.spinner("Looking for the S3 login…"):
            name, problem = chosen_login.in_use(), ""
    except ValueError as error:
        name, problem = "", str(error)
    if name:
        text, change = st.columns([5, 1], vertical_alignment="center")
        text.markdown(f"**S3 login:** {name}")
        with change.popover("Change", width="stretch"):
            _choose(key)
        return
    with st.container(border=True):
        st.markdown("**S3 login**")
        st.caption(problem or "Choose how pg2lake signs in to S3.")
        _choose(key)


def s3_trouble(message: str, key: str) -> None:
    """Below an error: the S3 login, if the error came from S3. Nothing for others."""
    if re.search(r"S3|s3://|AWS|HTTP", message):
        s3_login(key)


def show_s3_error(error: Exception, settings: Settings, key: str) -> None:
    """Why something in S3 couldn't be used, with the login to repair it. Other errors are shown as usual."""
    if why := s3.explain(error):
        st.error(why)
        s3_login(key)
    else:
        show_error(error, settings)
        s3_trouble(str(error), key)


def _choose(key: str) -> None:
    """Both ways to sign in."""
    if st.radio("Sign in with", [AWS, KEY], key=f"{key}_how", horizontal=True) == AWS:
        _aws_login(key)
    else:
        _access_key(key)


def _aws_login(key: str) -> None:
    """Pick one of the computer's AWS logins, or sign in through the browser."""
    logins, tool = {login.name: login for login in aws_logins.found()}, aws_logins.has_tool()
    if not logins:
        if not tool:
            st.caption("There is none yet, and signing in needs [AWS's command line tool](https://aws.amazon.com/cli/). "
                       "You can use an access key instead.")
        elif st.button("Sign in with AWS", type="primary", key=f"{key}_new"):
            _sign_in(AwsLogin(aws_logins.NEW_LOGIN))
        return
    chosen = chosen_login.saved_aws_login()
    name = st.selectbox("AWS login", list(logins), index=list(logins).index(chosen) if chosen in logins else 0, key=f"{key}_profile")
    if st.button("Use this login", type="primary", key=f"{key}_use"):
        _use(name)
    if logins[name].browser and tool:
        if st.button("Sign in again", key=f"{key}_again", help="Opens AWS in the browser of the computer pg2lake runs on."):
            _sign_in(logins[name])
        st.caption("A browser login ends after some hours. For replication that must keep running, use an access key.")


def _sign_in(login: AwsLogin) -> None:
    """Wait until the user has signed in in the browser, then use that login."""
    job, until = aws_logins.SignIn(login), time.monotonic() + SIGN_IN_LIMIT_S
    try:
        with st.spinner("Finish signing in in the browser tab that AWS opened…"):
            tick = st.empty()
            while job.waiting() and time.monotonic() < until:
                time.sleep(0.5)
                tick.empty()             # lets Streamlit stop this run when the user clicks something else
        if job.waiting():
            st.error("Nobody signed in for 5 minutes. Try again.")
            return
        problem = job.problem()
    finally:
        job.end()
    if problem:
        st.error(f"AWS didn't sign in: {problem}")
        return
    _use(login.name)


def _access_key(key: str) -> None:
    """Enter an access key."""
    with st.form(f"{key}_form", border=False):
        st.text_input("Access key ID", key=f"{key}_id")
        st.text_input("Secret access key", type="password", key=f"{key}_secret")
        st.text_input("Address, only if it isn't AWS", placeholder="https://minio.example.com:9000", key=f"{key}_endpoint")
        st.caption(f"Saved in `{chosen_login.saved_in()}`, which only you can read. Keep that file out of Git.")
        st.form_submit_button("Save", type="primary", on_click=_save_key, args=(key,))
    if problem := st.session_state.pop(f"{key}_problem", ""):
        st.error(problem)


def _save_key(key: str) -> None:
    """Save the access key that was entered, and take the secret out of the page. Only possible before the page is
    drawn again, so this is what the button calls."""
    key_id, secret, endpoint = (st.session_state[f"{key}_{name}"].strip() for name in ("id", "secret", "endpoint"))
    st.session_state[f"{key}_secret"] = ""
    try:
        chosen_login.use_key(key_id, secret, endpoint)
        _changed()
    except (ValueError, OSError) as error:
        st.session_state[f"{key}_problem"] = str(error)


def _changed() -> None:
    """Make every result that depends on the login count as old."""
    st.session_state[VERSION_KEY] = st.session_state.get(VERSION_KEY, 0) + 1


def _use(name: str) -> None:
    """Use an AWS login and draw the page again with it."""
    try:
        chosen_login.use_aws(name)
    except (ValueError, OSError) as error:
        st.error(str(error))
        return
    _changed()
    st.rerun()
