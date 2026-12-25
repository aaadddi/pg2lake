"""Chart colours, the same on every page. Colour-blind readers can tell neighbours apart, in both themes."""

import streamlit as st

# (light theme, dark theme), always used in this order.
SERIES = [("#257de0", "#338ced"), ("#f47230", "#e76624"), ("#00b894", "#00a888"), ("#f2a600", "#d28e05")]


def series_colors() -> list[str]:
    """The colours for the first, second, third... series, for the theme in use."""
    theme = 0 if st.context.theme.type == "light" else 1
    return [pair[theme] for pair in SERIES]


def main_color() -> str:
    """The colour of a chart with a single series."""
    return series_colors()[0]
