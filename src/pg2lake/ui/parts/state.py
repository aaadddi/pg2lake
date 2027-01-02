"""What the pages know about the open connection: its tables, the engines, and the copies they can read.

app.py loads it once per rerun and hands it to the pages. The engines, with their views over every copy, are expensive:
they are built once and kept, until an Iceberg table changes or reload_lake() is called.
"""

from dataclasses import dataclass

import streamlit as st

from ... import sources
from ...connection.config import Settings, source_id
from ...copies import dropped, lakehouse
from ...query import presets
from ...query.engines import available, open_engines
from ...query.runner import in_order, target_label


@dataclass
class State:
    """One connection, as this rerun found it. An error is kept, so that each page decides what it can still show."""

    settings: Settings
    source_tables: list[str]
    source_error: Exception | None
    engines: dict                       # {"duckdb": engine}
    targets: dict[str, list[str]]       # {"iceberg": tables}: what DuckDB, which reads every target, can open
    problems: dict[str, dict]           # {"iceberg.customer": {reason: [engines]}}: usually one reason for all
    lake_error: Exception | None
    examples: dict[str, dict]           # example queries for the tables that have copies

    def table_names(self) -> list[str]:
        """Every table in the source or among the copies, even copies that can't be read."""
        return sorted({*self.source_tables, *(t for ts in self.targets.values() for t in ts),
                       *(p.split(".", 1)[1] for p in self.problems)})

    def table_status(self, name: str, replicated: bool) -> str:
        """A few words for the list on the Tables page; a copy's details explain and fix it."""
        bad = [target_label(p.split(".", 1)[0]) for p, reasons in self.problems.items()
               if p.split(".", 1)[1] == name and "DuckDB" in {e for es in reasons.values() for e in es}]
        return ", ".join([*(["replicated"] if replicated else []), *(f"{b} needs an update" for b in bad)])


# One entry: all ClickHouse engines share one embedded server, so views for a second database would
# replace the first one's. Switching database rebuilds the engines instead.
@st.cache_resource(max_entries=1)
def lake_engines(generation: int, warehouse: str, versions: tuple, _settings):
    """Every installed engine, each with views over every copy it can read. `versions` is only a cache key:
    views read one table version, so a commit by CDC or table maintenance needs new ones."""
    return open_engines(_settings, available())


@st.cache_data(ttl=300, max_entries=8, show_spinner=False)
def example_queries(source: str, tables: tuple[str, ...], _settings) -> dict:
    """Example queries for these tables (presets.for_tables)."""
    return presets.for_tables(_settings, list(tables))


def reload_lake():
    """Bump the generation number, so lake_engines() builds fresh engines on the next rerun."""
    st.session_state.lake_generation += 1


def _note_old_copies(settings: Settings) -> None:
    """Delete old copies on this computer, and keep what to say about them and those in S3 for the Overview page. What was deleted
    is known only once, so it is collected; problems are replaced by those of the newest try."""
    here, in_s3 = dropped.clean(settings), dropped.take_unseen(settings)
    saved = st.session_state.get("old_copies", {"done": [], "s3_problems": []})
    done = saved["done"] + [r for r in (here.result(), in_s3.result() if in_s3 else "") if r]
    s3_problems = in_s3.problems if in_s3 else saved["s3_problems"]
    said = [*done, dropped.Cleaned(problems=here.problems + s3_problems).message()]
    st.session_state.old_copies = {"done": done, "s3_problems": s3_problems, "said": " ".join(filter(None, said))}


def load(settings: Settings) -> State:
    """Look at the source and the copies."""
    st.session_state.setdefault("lake_generation", 0)
    _note_old_copies(settings)
    try:
        source_tables, source_error = sources.list_tables(settings), None
    except Exception as e:
        source_tables, source_error = [], e

    try:
        engines = lake_engines(st.session_state.lake_generation, str(settings.warehouse),
                               lakehouse.every_version(settings), settings)
        targets = {t: engines["duckdb"].targets[t] for t in in_order(engines["duckdb"].targets)}
        problems, lake_error = {}, None
        for e in engines.values():
            for name, why in e.problems.items():
                problems.setdefault(name, {}).setdefault(why, []).append(e.label)
    except Exception as e:
        engines, targets, problems, lake_error = {}, {}, {}, e

    # Examples for the tables that have copies; before the first conversion, for everything in the source.
    try:
        converted = {t for ts in targets.values() for t in ts}
        examples = example_queries(source_id(settings), tuple(t for t in source_tables if t in converted or not converted),
                                   settings)
    except Exception:
        examples = {}
    return State(settings, source_tables, source_error, engines, targets, problems, lake_error, examples)
