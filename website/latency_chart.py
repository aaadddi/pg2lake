"""The homepage's latency plot, drawn as HTML from a saved benchmark's queries.csv.

One row per query, one lane per engine, one dot per file format, and a line for Postgres. The axis is
logarithmic: the medians run from a fifth of a millisecond to several seconds.
"""

import csv
import html
import math
from pathlib import Path

LOW, HIGH = 0.1, 10_000          # ends of the axis, in milliseconds
TICKS = {0.1: "0.1 ms", 1: "1 ms", 10: "10 ms", 100: "100 ms", 1000: "1 s", 10_000: "10 s"}
ENGINES = ["DuckDB", "ClickHouse", "Spark"]


def position(ms: float) -> str:
    """Where a time sits on the axis, as a percentage of its width."""
    share = math.log10(ms / LOW) / math.log10(HIGH / LOW)
    return f"{share * 100:.2f}%"


def label(ms: float) -> str:
    """A time as the plot writes it: 0.21 ms, 19 ms, 1,215 ms."""
    return f"{ms:,.0f} ms" if ms >= 100 else f"{ms:.2g} ms"


def read_medians(path: Path) -> dict[str, dict[str, list[tuple[str, float]]]]:
    """query -> engine -> [(format, median ms)], leaving out pairs an engine can't read."""
    queries: dict[str, dict[str, list[tuple[str, float]]]] = {}
    with path.open(newline="") as f:
        for row in csv.DictReader(f):
            if row["median_ms"]:
                engines = queries.setdefault(row["query"], {})
                engines.setdefault(row["engine"], []).append((row["target"], float(row["median_ms"])))
    return queries


def lane_html(engine: str, medians: list[tuple[str, float]]) -> str:
    """One engine's lane: its name and a dot per format, with the numbers on hover."""
    dots = "".join(f'<i style="left:{position(ms)}" title="{html.escape(f"{engine}, {name}: {label(ms)}")}"></i>'
                   for name, ms in medians)
    return f'<div class="lane"><span>{engine}</span><div>{dots}</div></div>'


def latency_chart(path: Path) -> str:
    """The whole plot. Its figures are also in the benchmark page's table."""
    rows = []
    for query, engines in read_medians(path).items():
        postgres = engines["Postgres"][0][1]
        lanes = "".join(lane_html(e, engines[e]) for e in ENGINES if e in engines)
        rows.append(f'<div class="query"><p>{html.escape(query)}<b>Postgres {label(postgres)}</b></p><div class="lanes">{lanes}'
                    f'<div class="overlay"><u style="left:{position(postgres)}"></u></div>'
                    f"</div></div>")
    ticks = "".join(f'<span style="left:{position(ms)}">{text}</span>' for ms, text in TICKS.items())
    return f'<div class="plot">{"".join(rows)}<div class="axis"><div>{ticks}</div></div></div>'
