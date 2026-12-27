"""What the pages show when some tables can't be opened, because their disk isn't connected.

Tables in S3 aren't looked for here: S3 is only asked when the user opens one."""

import streamlit as st

from ...cdc import state
from ...connection import workspaces
from ...connection.config import Settings
from ...copies import lakehouse
from .utils import show_error


def explain_missing(settings: Settings) -> bool:
    """Name the tables whose files are gone and what to do. Returns whether there are any."""
    return any([_explain(workspace) for workspace in workspaces.every(settings).values()])


def _explain(settings: Settings) -> bool:
    """explain_missing for the tables of one workspace."""
    missing, name = lakehouse.missing_tables(settings), workspaces.name_of(settings)
    if not missing:
        return False
    st.error(f"The files of {', '.join(missing)} can't be found.")
    st.markdown("They should be in:\n" + "\n".join(f"- `{folder}`" for folder in sorted(set(missing.values()))))
    st.markdown("If that folder is on a disk that isn't connected, connect it and press **Check again**. If it was moved, "
                "move it back.")
    st.button("Check again", key=f"missing_check_{name}")
    pipeline = state.load(settings.warehouse)
    replicated = [table for table in missing if pipeline and table in pipeline.tables]
    if replicated:
        st.caption(f"If the files are gone for good, open **{name}** on the Replication page and press "
                   "**Stop replicating** first.")
        return True
    with st.popover("The files are gone for good"):
        st.write(f"Remove {', '.join(missing)} from the list of Iceberg tables? Tables in your database and other copies "
                 "are not touched.")
        if st.button("Remove from the list", key=f"missing_remove_{name}"):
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
