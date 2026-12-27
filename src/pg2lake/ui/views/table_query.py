"""The query part of a table's page: run SQL on the source, on copies, or on both and compare."""

import pandas as pd
import streamlit as st

from ...connection.config import Settings, redact
from ...formatting import counted
from ...sources import LABELS, Column
from ...sources import query as source_query
from ...sources.query import SOURCE, PlaceResult, place_label
from ..parts import places as where
from ..parts.s3_login import s3_trouble
from ..parts.utils import figures

RESULT_KEY = "table_query_result"
TIMED_RUNS = 3                    # when comparing times; one run in one place is enough to see its rows
SHOWN_ROWS = 1000


def render(settings: Settings, table: str, columns: list[Column], ready: list[str], duck) -> None:
    """The SQL field, where to run it, and the last result. `ready` are the formats of the copies that can be read."""
    st.subheader("Query")
    source = LABELS[settings.kind]
    sql_key = f"table_sql_{table}"
    if sql_key not in st.session_state:
        st.session_state[sql_key] = source_query.starter_query(settings, table, columns)
    sql = st.text_area("SQL", key=sql_key, height=130, help=f"One SELECT, written for {source}. It can use other tables too.")
    places = st.multiselect("Run on", [SOURCE, *ready], default=[SOURCE, *where.chosen_first(duck, ready, table)[:1]],
                            key=f"table_places_{table}", format_func=lambda place: (
                                place_label(settings, place) if place == SOURCE else where.label(duck, place, table)))
    comparing = SOURCE in places and len(places) > 1
    if not ready:
        st.caption(f"This table has no copy that can be queried yet. With one, you can compare it with {source} here.")
    elif comparing:
        st.caption(f"Runs {TIMED_RUNS} times in each place, and shows the median time.")
    if st.button("Run and compare" if comparing else "Run", type="primary", disabled=not places or not sql.strip(),
                 key="table_query_run"):
        with st.spinner("Running…"):
            results = source_query.run_places(settings, duck, sql, places, TIMED_RUNS if len(places) > 1 else 1)
        st.session_state[RESULT_KEY] = (table, sql, results)
    shown_table, shown_sql, results = st.session_state.get(RESULT_KEY, (None, "", []))
    if shown_table == table:
        if shown_sql != sql:
            st.caption("The result below is from the query before you changed it.")
        _report(settings, shown_sql, results)


def _report(settings: Settings, sql: str, results: list[PlaceResult]) -> None:
    """Are the results the same, how long did each place take, and the rows."""
    if len(results) > 1:
        _comparison(settings, sql, results)
    for r in results:
        if r.result.error:
            st.error(f"**{r.label}:** {redact(r.result.error, settings.dsn, settings.kind)}")
    s3_trouble(" ".join(r.result.error or "" for r in results if r.place != SOURCE), "table_query_s3_login")
    good = [r for r in results if not r.result.error]
    if not good:
        return
    if len(results) == 1:
        rows = good[0].result
        st.caption(f"{_count(rows)} in {_ms(rows.median)}")
    for tab, r in zip(st.tabs([r.label for r in good]), good):
        with tab:
            st.dataframe(as_frame(r.result.columns, r.result.rows[:SHOWN_ROWS]), hide_index=True, width="stretch")
            if len(r.result.rows) > SHOWN_ROWS:
                st.caption(f"The first {SHOWN_ROWS:,} rows.")


def _comparison(settings: Settings, sql: str, results: list[PlaceResult]) -> None:
    """The verdict, the times, and one line per place."""
    source = results[0] if results[0].place == SOURCE else None
    compared = [r for r in results if r.same is not None]
    different = [r for r in compared if not r.same]
    timed = [r for r in results if not r.result.error]
    numbers = {}
    if source:
        numbers["Results"] = "Different" if different else "Same" if compared and len(compared) == len(results) - 1 else "Not compared"
    if len(timed) > 1:
        fastest, slowest = min(timed, key=lambda r: r.result.median), max(timed, key=lambda r: r.result.median)
        numbers["Fastest"] = fastest.label
        numbers[f"Faster than {slowest.label}"] = f"{slowest.result.median / fastest.result.median:,.1f}×"
    if numbers:
        figures(numbers)

    st.dataframe(pd.DataFrame([{
        "place": r.label,
        "result": "failed" if r.result.error else "reference" if r is source else
                  {True: "same", False: "different", None: "not compared" if source else "—"}[r.same],
        "rows": "—" if r.result.error else _count(r.result, unit=False),
        "median time": _ms(r.result.median), "fastest": _ms(r.result.best),
    } for r in results]), hide_index=True, width="stretch")
    for r in results:
        if r.same is not True and r.note and not r.result.error and not (source and source.result.error):
            (st.warning if r.same is False else st.info)(f"**{r.label}:** {r.note}")
    if different:
        with st.expander("Why can results be different?"):
            st.markdown(_reasons(settings, sql))


def _reasons(settings: Settings, sql: str) -> str:
    """What to check before blaming the copy."""
    source, words = LABELS[settings.kind], sql.lower().split()
    reasons = [f"**The data changed.** A copy holds {source}'s rows from when it was made or last replicated. "
               "**Verify** on the Convert page checks whether every row is still the same."]
    if "limit" in words and "order" not in words:
        reasons.insert(0, "**LIMIT without ORDER BY.** Each place may then pick other rows. Add an ORDER BY on the primary key.")
    if settings.kind == "mysql":
        reasons.append("**The databases answer differently.** MySQL usually ignores upper and lower case when it compares "
                       "text, and rounds divisions to 4 more decimals. DuckDB does neither.")
    else:
        reasons.append("**The databases answer differently.** In Postgres, `1/2` is 0 for whole numbers, and in DuckDB 0.5. "
                       "They can also order text differently.")
    return "\n".join(f"- {r}" for r in reasons)


def _count(result, unit: bool = True) -> str:
    """The number of rows; "over" if not all were fetched."""
    text = counted(len(result.rows), "row") if unit else f"{len(result.rows):,}"
    return f"over {text}" if result.truncated else text


def _ms(seconds: float | None) -> str:
    """A time in milliseconds, or in seconds from 10 up."""
    if seconds is None:
        return "—"
    return f"{seconds * 1000:,.1f} ms" if seconds < 10 else f"{seconds:,.1f} s"


def as_frame(columns: list[str], rows: list[tuple]) -> pd.DataFrame:
    """Rows as a table Streamlit can show: unique column names, and values it has no display for as text."""
    names, seen = [], {}
    for name in columns:
        seen[name] = seen.get(name, 0) + 1
        names.append(name if seen[name] == 1 else f"{name} ({seen[name]})")
    frame = pd.DataFrame(rows, columns=names, dtype=object)
    for name in names:
        values = [v for v in frame[name] if v is not None]
        # A browser can't hold larger whole numbers exactly.
        if len({type(v) for v in values}) > 1 or any(
                not isinstance(v, (int, float, str)) or isinstance(v, int) and abs(v) >= 2**53 for v in values):
            frame[name] = [None if v is None else v if isinstance(v, str) else v.hex(" ") if isinstance(v, bytes) else str(v)
                           for v in frame[name]]
    return frame
