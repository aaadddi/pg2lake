"""Tables that were copied again as a whole, because the source can change rows without logging it (MySQL's foreign keys). Then the
list of changes isn't everything that changed, and the pages say so."""

import streamlit as st

from ...cdc import history
from ...cdc.history import Snapshot
from ...connection.config import Settings
from ...formatting import plain
from ...sources import LABELS

LOOKED_AT = 500                 # the newest snapshots


def copied_again(snapshots: list[Snapshot]) -> list[str]:
    """The tables that were copied again in these snapshots."""
    return sorted({table for snapshot in snapshots for table, now in snapshot.tables.items() if now.copied})


def note(settings: Settings) -> None:
    """For a page that lists changes: which tables can have changed in other ways too. Nothing if there are none."""
    if tables := copied_again(history.snapshots(settings.warehouse, LOOKED_AT)):
        st.caption(f"Not everything is listed for {plain(', '.join(tables))}: {LABELS[settings.kind]} doesn't log rows that a foreign key "
                   "changes. These tables were copied again instead. The Snapshots page shows when.")
