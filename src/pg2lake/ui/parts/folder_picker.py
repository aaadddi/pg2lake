"""A text field for a folder with a "Browse" button next to it.

The folders are those of the computer pg2lake runs on. A browser's own file dialog can't be used: it never
tells a page the path that was chosen.
"""

from pathlib import Path

import streamlit as st


def folder_input(label: str, key: str, help: str | None = None) -> str:
    """The typed or chosen path. st.session_state[key] holds it and must be set before the first call."""
    field, browse = st.columns([4, 1], vertical_alignment="bottom")
    typed = field.text_input(label, key=key, help=help)
    with browse.popover("Browse", width="stretch"):
        _browser(key)
    return typed


def _browser(key: str) -> None:
    """Walk through folders, starting from the typed one."""
    position_key = f"{key}_browsing"
    here = Path(st.session_state.get(position_key) or _nearest_folder(st.session_state[key]))
    st.markdown(f"`{here}`")
    st.button("Use this folder", type="primary", key=f"{key}_use", on_click=_choose, args=(key, here))
    if here != here.parent:
        st.button("Up", icon=":material/arrow_upward:", key=f"{key}_up", on_click=_open, args=(position_key, here.parent))
    try:
        folders = _subfolders(here)
    except OSError:
        st.caption("This folder can't be opened.")
        return
    if not folders:
        st.caption("No folders in here.")
        return
    # The key has the path in it, so that each folder's list starts with nothing chosen.
    list_key = f"{key}_list_{here}"
    st.selectbox("Open a folder", folders, index=None, key=list_key, placeholder="Choose a folder",
                 on_change=_open_selected, args=(position_key, here, list_key))


def _nearest_folder(text: str) -> Path:
    """The typed folder or, while it doesn't exist, the closest one above it. The home folder if there is none."""
    path = Path(text.strip() or "~").expanduser()
    if not path.is_absolute():
        return Path.home()
    return next((p for p in (path, *path.parents) if p.is_dir()), Path.home())


def _subfolders(folder: Path) -> list[str]:
    """Names of the visible folders in a folder, in alphabetical order."""
    return sorted((p.name for p in folder.iterdir() if p.is_dir() and not p.name.startswith(".")), key=str.lower)


def _open(position_key: str, folder: Path) -> None:
    """Show another folder."""
    st.session_state[position_key] = str(folder)


def _open_selected(position_key: str, here: Path, list_key: str) -> None:
    """Show the folder picked from the list."""
    if name := st.session_state[list_key]:
        _open(position_key, here / name)


def _choose(key: str, folder: Path) -> None:
    """Put the folder in the text field."""
    st.session_state[key] = str(folder)
