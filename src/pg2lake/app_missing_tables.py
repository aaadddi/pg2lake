"""What the pages show when the files of some tables can't be found, such as on a disk that isn't connected."""

import streamlit as st

from . import lakehouse
from .app_utils import show_error
from .cdc import state
from .config import Settings


def explain_missing(settings: Settings) -> bool:
    """Name the tables whose files are gone and what to do. Returns whether there are any."""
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


def _forget(settings: Settings, tables: list[str]) -> None:
    """Take tables without files out of the Iceberg catalog."""
    try:
        for table in tables:
            lakehouse.drop_table(settings, table)
    except Exception as error:
        show_error(error, settings)
        return
    st.rerun()
