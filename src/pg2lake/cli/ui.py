"""`pg2lake ui`: start the interface."""

import subprocess
import sys
from pathlib import Path

from ..connection.config import NoDatabase, to_environment
from .common import get_settings


def cmd_ui(args) -> None:
    """`pg2lake ui`: start the Streamlit interface; extra arguments go to `streamlit run`."""
    import importlib.util
    import os

    if importlib.util.find_spec("streamlit") is None:
        raise ValueError('The interface needs the ui extra: pip install "pg2lake[ui]"')
    app = Path(__file__).parents[1] / "ui" / "app.py"
    # The connection goes through the environment, not the arguments: those show up in `ps`.
    try:
        env = {**os.environ, **to_environment(get_settings())}
    except NoDatabase:          # the interface can connect to one itself
        env = dict(os.environ)
    sys.exit(subprocess.call([sys.executable, "-m", "streamlit", "run", str(app), *args.extra], env=env))


def add_commands(sub) -> None:
    """Add `ui` to the parser."""
    p = sub.add_parser("ui", help="open the comparison interface in your browser (extra options go to streamlit)")
    p.set_defaults(func=cmd_ui)
