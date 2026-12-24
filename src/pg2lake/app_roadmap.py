"""What is planned but not built, shown as "Coming soon" on the page where it will be.

Keep this in step with docs/PROJECT.md, section 16: only real plans belong here.
"""

import streamlit as st

# Page address -> [(feature, what it will do)]
COMING_SOON = {
    "tables": [
        ("Cloud copies", "See and download copies kept in Google Cloud Storage or AWS S3."),
    ],
    "convert": [
        ("Cloud destinations", "Write copies to Google Cloud Storage or AWS S3."),
        ("Partitioning", "Split a table into folders by date. For now: `pg2lake convert --partition-by`."),
    ],
    "replication": [
        ("Cloud destinations", "Keep tables in Google Cloud Storage or AWS S3 up to date."),
        ("Schema changes", "Follow added columns without a new first snapshot."),
        ("More tables", "Add a table without starting over, and replicate partitioned tables."),
    ],
    "snapshots": [("MySQL", "Take snapshots of a MySQL database's changes.")],
    "changes": [("MySQL", "Read changes from a MySQL database's log.")],
    "query": [("MySQL", "Run queries on a live MySQL database next to its copies.")],
    "benchmark": [
        ("Layout benchmark", "Compare a plain export with pg2lake's file layout."),
        ("MySQL", "Benchmark a live MySQL database against its copies."),
    ],
    "storage": [("Cloud storage", "Size and number of files in Google Cloud Storage or AWS S3.")],
    "doctor": [
        ("Automatic fixes", "Check and fix tables on a schedule."),
        ("Delta tables", "Health checks for Delta, not only Iceberg."),
    ],
}


def show_coming_soon(page: str) -> None:
    """The planned features of a page, at its end. Nothing if there are none."""
    features = COMING_SOON.get(page, [])
    if not features:
        return
    st.divider()
    st.markdown("**Coming soon**")
    for column, (feature, description) in zip(st.columns(3), features):
        with column.container(border=True, height="stretch"):
            st.markdown(f":gray[{feature}]")
            st.caption(description)


def show_coming_soon_page(title: str, source: str) -> None:
    """A whole page that doesn't work for this kind of database yet."""
    st.title(title)
    with st.container(border=True):
        st.markdown(f"**Coming soon for {source}**")
        st.caption(f"{title} works with Postgres for now. Convert, Storage and Doctor work with {source} today.")
