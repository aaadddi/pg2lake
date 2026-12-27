"""What the pages show when some tables can't be opened: their disk isn't connected, or S3 can't be used."""

import streamlit as st

from ...cdc import state
from ...connection.config import Settings
from ...copies import lakehouse
from ...copies.catalog import is_s3
from .s3_login import s3_login, version
from .utils import show_error


def explain_missing(settings: Settings) -> bool:
    """Name the tables whose files are gone and what to do. Returns whether there are any."""
    if _explain_s3(settings):
        return True
    missing = lakehouse.missing_tables(settings)
    if not missing:
        return False
    st.error(f"The files of {', '.join(missing)} can't be found.")
    st.markdown("They should be in:\n" + "\n".join(f"- `{folder}`" for folder in sorted(set(missing.values()))))
    st.markdown("If that folder is on a disk that isn't connected, connect it and press **Check again**. If it was moved, "
                "move it back.")
    st.button("Check again", key="missing_check")
    pipeline = state.load(settings.warehouse)
    replicated = [table for table in missing if pipeline and table in pipeline.tables]
    if replicated:
        st.caption("If the files are gone for good, press **Stop replicating** on the Replication page first.")
        return True
    with st.popover("The files are gone for good"):
        st.write(f"Remove {', '.join(missing)} from the list of Iceberg tables? Tables in your database and other copies "
                 "are not touched.")
        if st.button("Remove from the list", key="missing_remove"):
            _forget(settings, list(missing))
    return True


@st.cache_data(ttl=30, show_spinner="Looking for the tables in S3…")
def _unreadable(tables: tuple, login: tuple, _settings: Settings) -> dict[str, str]:
    """lakehouse.unreadable_in_s3, asked at most twice a minute for the same tables and login."""
    return lakehouse.unreadable_in_s3(_settings)


def _explain_s3(settings: Settings) -> bool:
    """Say why tables in S3 can't be opened. Returns whether there are any."""
    versions = lakehouse.versions(settings)
    if not any(is_s3(place) for _, place in versions):
        return False
    unreadable = _unreadable(versions, version(), settings)
    if not unreadable:
        return False
    st.error(f"{', '.join(unreadable)} can't be opened. {next(iter(unreadable.values()))}")
    st.markdown("Fix the login or the connection, then press **Check again**. Replication continues by itself from where it "
                "stopped. Until then, Postgres keeps the log it needs, which takes space on its disk.")
    s3_login("missing_s3_login")
    if st.button("Check again", key="missing_check_s3"):
        _unreadable.clear()
        st.rerun()
    return True


def _forget(settings: Settings, tables: list[str]) -> None:
    """Take tables without files out of the Iceberg catalog."""
    try:
        for table in tables:
            lakehouse.drop_table(settings, table)
    except Exception as error:
        show_error(error, settings)
        return
    st.rerun()
