"""Charts for metadata reports whose size does not grow with the number of genomes.

A histogram drawn by the browser needs every value, and a scatter plot needs every
point: 45 MB for the Salmonella enterica time page. Values are counted here and only
the counts are sent. Every genome is counted; none is sampled or left out.
"""

from __future__ import annotations

import math
from typing import Any

import numpy as np
import pandas as pd
import plotly.graph_objects as go

# Below this, each genome keeps its own point.
MAX_POINTS = 3000


def bin_edges(values: np.ndarray, target: int) -> tuple[np.ndarray, bool]:
    """Round, equal bins (1, 2 or 5 times a power of ten), at most about `target` of them."""
    low, high = float(values.min()), float(values.max())
    whole = bool(np.all(values == np.floor(values)))
    rough = (high - low) / target
    if rough <= 0:
        step = 1.0 if whole else (abs(low) or 1.0) / 10
    else:
        scale = 10.0 ** math.floor(math.log10(rough))
        step = next(factor * scale for factor in (1, 2, 5, 10) if factor * scale >= rough * (1 - 1e-9))
    if whole:
        step = max(1.0, step)
    first = math.floor(low / step + 1e-9)
    bins = max(1, math.floor(high / step + 1e-9) - first + 1)
    return (first + np.arange(bins + 1)) * step, whole


def bin_index(values: np.ndarray, edges: np.ndarray) -> np.ndarray:
    return np.clip(np.floor((values - edges[0]) / (edges[1] - edges[0]) + 1e-9).astype(int), 0, len(edges) - 2)


def _number(value: float) -> str:
    return f"{value:,.0f}" if float(value).is_integer() else f"{value:,.4g}"


def bin_label(low: float, high: float, whole: bool, *, year: bool = False) -> str:
    show = (lambda value: f"{value:.0f}") if year else _number
    last = high - 1 if whole else high
    return show(low) if whole and last <= low else f"{show(low)} to {show(last)}"


def histogram(values: Any, *, title: str, x_title: str, color: str, nbins: int = 30, year: bool = False) -> go.Figure:
    numbers = np.asarray(values, dtype=float)
    edges, whole = bin_edges(numbers, nbins)
    counts = np.bincount(bin_index(numbers, edges), minlength=len(edges) - 1)
    width = float(edges[1] - edges[0])
    # A one-year or one-contig bin is centred on its value.
    centres = edges[:-1] if whole and width == 1 else edges[:-1] + width / 2
    figure = go.Figure(go.Bar(
        x=[float(value) for value in centres], y=[int(count) for count in counts], width=width, marker={"color": color},
        customdata=[bin_label(low, high, whole, year=year) for low, high in zip(edges[:-1], edges[1:])],
        text=[f"{count:,}" if count else "" for count in counts], textposition="outside", cliponaxis=False,
        hovertemplate=f"{x_title}: %{{customdata}}<br>Genomes: %{{y:,}}<extra></extra>",
    ))
    figure.update_layout(title={"text": title}, xaxis_title=x_title, yaxis_title="Genomes", showlegend=False, bargap=0)
    return figure


def value_by_year(frame: pd.DataFrame, field: str, *, title: str, color: str, opacity: float = 0.7) -> go.Figure:
    """One point per genome, or for a large taxon one mark per year and value range, coloured by the number of genomes."""
    years = frame["Year"].to_numpy(dtype=float)
    values = frame[field].to_numpy(dtype=float)
    if len(frame) <= MAX_POINTS:
        trace = go.Scatter(x=years.tolist(), y=values.tolist(), mode="markers", marker={"color": color, "opacity": opacity}, name="",
                           hovertemplate=f"Year: %{{x:.0f}}<br>{field}: %{{y:,}}<extra></extra>")
    else:
        edges, whole = bin_edges(values, 100)
        cells = pd.DataFrame({"year": years, "bin": bin_index(values, edges)}).value_counts().reset_index(name="genomes").sort_values("genomes")
        counts = cells["genomes"].to_numpy()
        powers = list(range(int(math.floor(math.log10(counts.max()))) + 1))
        trace = go.Scatter(
            x=cells["year"].astype(int).tolist(), y=[float(edges[i] + (edges[1] - edges[0]) / 2) for i in cells["bin"]], mode="markers", name="",
            marker={
                "symbol": "square", "size": 8, "color": np.log10(counts).round(3).tolist(), "colorscale": [[0, "#e6dcc8"], [1, color]], "cmin": 0,
                "colorbar": {"title": {"text": "Genomes"}, "tickvals": powers, "ticktext": [f"{10 ** power:,}" for power in powers], "len": 0.8},
            },
            customdata=[[bin_label(edges[i], edges[i + 1], whole), int(count)] for i, count in zip(cells["bin"], counts)],
            hovertemplate=f"Year: %{{x}}<br>{field}: %{{customdata[0]}}<br>Genomes: %{{customdata[1]:,}}<extra></extra>",
        )
    figure = go.Figure(trace)
    figure.update_layout(title={"text": title}, xaxis_title="Year", yaxis_title=field, showlegend=False)
    return figure
