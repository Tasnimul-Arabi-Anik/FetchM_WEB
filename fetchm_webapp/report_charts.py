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
        text=[f"{count:,}" if count else "" for count in counts] if len(counts) <= 15 else None, textposition="outside", cliponaxis=False,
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
                "colorbar": {"title": {"text": "Genomes"}, "tickvals": powers, "ticktext": [f"{10 ** power:,}" for power in powers], "len": 0.8, "thickness": 12, "outlinewidth": 0},
            },
            customdata=[[bin_label(edges[i], edges[i + 1], whole), int(count)] for i, count in zip(cells["bin"], counts)],
            hovertemplate=f"Year: %{{x}}<br>{field}: %{{customdata[0]}}<br>Genomes: %{{customdata[1]:,}}<extra></extra>",
        )
    figure = go.Figure(trace)
    figure.update_layout(title={"text": title}, xaxis_title="Year", yaxis_title=field, showlegend=False)
    return figure


# One look for every report chart. Standardized values are teal, values as submitted are brown.
FONT = 'Aptos, "IBM Plex Sans", "Segoe UI", Helvetica, Arial, sans-serif'
INK = "#102232"
MUTED = "#5f707c"
GRID = "rgba(16,34,50,0.09)"
STANDARDIZED = "#0e6f65"
SUBMITTED = "#a9763a"
MISSING = {"", "absent", "unknown", "not provided", "not applicable", "missing", "none", "nan"}


def style(figure: go.Figure) -> go.Figure:
    figure.update_layout(
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", font={"family": FONT, "size": 13, "color": INK},
        hoverlabel={"font": {"family": FONT, "size": 13}, "bgcolor": "#ffffff", "bordercolor": "#bfccc8"}, separators=".,",
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.02, "x": 0},
        margin={"l": 12, "r": 24, "t": 18, "b": 44},
    )
    figure.update_xaxes(automargin=True, showgrid=True, gridcolor=GRID, zeroline=False, title_font={"color": MUTED, "size": 12}, tickfont={"color": MUTED})
    figure.update_yaxes(automargin=True, showgrid=True, gridcolor=GRID, zeroline=False, separatethousands=True, title_font={"color": MUTED, "size": 12}, tickfont={"color": MUTED})
    return figure


def usable(series: pd.Series) -> pd.Series:
    values = series.astype(str).str.strip()
    return values[~values.str.lower().isin(MISSING)]


def with_article(what: str) -> str:
    return f"{'an' if what[:1].lower() in 'aeio' else 'a'} {what}"


def note(given: int, total: int, shown: int, labels: int, what: str = "value") -> str:
    """How many genomes a chart stands on, and whether it shows every label."""
    share = f" ({100 * given / total:.1f}%)" if total else ""
    text = f"{given:,} of {total:,} genomes{share} have {with_article(what)}."
    return text + (f" The {shown} most common of {labels:,} are shown." if labels > shown else "")


def _short(label: str, limit: int = 44) -> str:
    return label if len(label) <= limit else label[: limit - 1].rstrip() + "…"


def ranked_bar(counts: list[tuple[str, int]], *, title: str, submitted: bool = False, total: int = 0) -> go.Figure:
    """Horizontal bars, largest on top. The height follows the number of bars."""
    rows = counts[::-1]
    genomes = [int(count) for _, count in rows]
    figure = go.Figure(go.Bar(
        x=genomes, y=list(range(len(rows))), orientation="h", marker={"color": SUBMITTED if submitted else STANDARDIZED}, width=0.72,
        text=[f"{count:,}" for count in genomes], textposition="outside", cliponaxis=False, textfont={"color": INK, "size": 12},
        customdata=[[label, f"{100 * count / total:.1f}%" if total else ""] for label, count in rows],
        hovertemplate="<b>%{customdata[0]}</b><br>%{x:,} genomes" + (" · %{customdata[1]} of all" if total else "") + "<extra></extra>",
    ))
    figure.update_layout(title={"text": title}, showlegend=False, height=max(150, 74 + 30 * len(rows)), xaxis_title="Genomes")
    style(figure)
    figure.update_yaxes(tickmode="array", tickvals=list(range(len(rows))), ticktext=[_short(str(label)) for label, _ in rows], showgrid=False, ticks="outside", ticklen=6, tickcolor="rgba(0,0,0,0)", tickfont={"color": INK, "size": 13}, range=[-0.6, len(rows) - 0.4])
    figure.update_xaxes(range=[0, max(genomes) * 1.12], rangemode="tozero", tickformat=",", nticks=6, **({"dtick": 1} if max(genomes) < 6 else {}))
    return figure


def coverage_bars(rows: list[dict[str, Any]], *, title: str) -> go.Figure:
    rows = rows[::-1]
    names = [row["label"] for row in rows]
    figure = go.Figure([
        go.Bar(name=name, x=[row[key] for row in rows], y=names, orientation="h", marker={"color": color}, customdata=[row[count] for row in rows],
               text=[f"{row[key]}%" for row in rows], textposition="outside", cliponaxis=False, hovertemplate="%{y}: %{customdata:,} genomes (%{x}%)<extra>" + name + "</extra>")
        for name, key, count, color in (("Standardized", "standardized_percent", "standardized_present", STANDARDIZED), ("As submitted", "raw_percent", "raw_present", SUBMITTED))
    ])
    figure.update_layout(title={"text": title}, barmode="group", height=100 + 52 * len(rows), xaxis_title="Share of genomes with a usable value (%)", legend_traceorder="normal")
    style(figure)
    figure.update_layout(margin={"t": 44})
    figure.update_xaxes(range=[0, 108], tickvals=[0, 25, 50, 75, 100])
    figure.update_yaxes(showgrid=False, ticks="outside", ticklen=6, tickcolor="rgba(0,0,0,0)", tickfont={"color": INK, "size": 13})
    return figure


# Places without a shape on the world map: small states and territories, seas, and former states. They are drawn as dots.
PLACE_POINTS = {
    "American Samoa": (-14.3, -170.7), "Arctic Ocean": (82, 0), "Atlantic Ocean": (25, -40), "Bahrain": (26.0, 50.5), "Baltic Sea": (58, 20), "Barbados": (13.2, -59.5),
    "Bermuda": (32.3, -64.8), "Cayman Islands": (19.3, -81.2), "Christmas Island": (-10.5, 105.7), "Cook Islands": (-21.2, -159.8), "Curacao": (12.2, -69.0),
    "Czechoslovakia": (49.4, 17.0), "Faroe Islands": (62.0, -6.9), "French Polynesia": (-17.6, -149.4), "Grenada": (12.1, -61.7), "Guam": (13.4, 144.8), "Guernsey": (49.5, -2.6), "Hong Kong": (22.3, 114.2), "Indian Ocean": (-20, 80),
    "Jersey": (49.2, -2.1), "Kiribati": (1.4, 173.0), "Kosovo": (42.6, 20.9), "Liechtenstein": (47.2, 9.6), "Line Islands": (1.9, -157.4), "Macau": (22.2, 113.5),
    "Maldives": (3.2, 73.2), "Malta": (35.9, 14.4), "Marshall Islands": (7.1, 171.2), "Martinique": (14.6, -61.0), "Mayotte": (-12.8, 45.2), "Mediterranean Sea": (35, 18), "Micronesia": (6.9, 158.2),
    "Montserrat": (16.7, -62.2), "North Sea": (56, 3), "Northern Mariana Islands": (15.2, 145.7), "Pacific Ocean": (5, -150), "Palau": (7.5, 134.6), "Palmyra Atoll": (5.9, -162.1),
    "Saint Helena": (-16.0, -5.7), "Saint Kitts and Nevis": (17.3, -62.7), "Saint Lucia": (13.9, -61.0), "Saint Martin": (18.1, -63.1), "Saint Vincent and the Grenadines": (13.2, -61.2), "Seychelles": (-4.7, 55.5),
    "Singapore": (1.35, 103.8), "Sint Maarten": (18.0, -63.1), "Southern Ocean": (-57, 20), "Soviet Union": (55.8, 37.6), "Tasman Sea": (-38, 160), "Tonga": (-21.2, -175.2), "Turks and Caicos Islands": (21.8, -71.8),
    "Virgin Islands": (18.3, -64.9), "Wallis and Futuna": (-13.3, -176.2), "Yugoslavia": (44.0, 20.0),
}
# The map library does not know these current names, or has no place for them.
MAP_NAMES = {"Eswatini": "Swaziland"}
NOT_ON_MAP: set[str] = set()


def country_map(counts: list[tuple[str, int]], *, title: str) -> go.Figure:
    """Colour follows powers of ten, so countries with few genomes stay visible beside the largest ones."""
    counts = [(name, count) for name, count in counts if name not in NOT_ON_MAP]
    genomes = np.array([count for _, count in counts], dtype=float)
    top = float(np.log10(genomes.max())) if len(genomes) else 1.0
    powers = list(range(int(math.floor(top)) + 1))
    areas = [(name, count) for name, count in counts if name not in PLACE_POINTS]
    points = [(name, count) for name, count in counts if name in PLACE_POINTS]
    hover = "<b>%{customdata[0]}</b><br>%{customdata[1]:,} genomes<extra></extra>"
    figure = go.Figure(go.Choropleth(
        locations=[MAP_NAMES.get(name, name) for name, _ in areas], locationmode="country names", z=[round(math.log10(count), 3) for _, count in areas], coloraxis="coloraxis",
        marker={"line": {"color": "#ffffff", "width": 0.5}}, customdata=[[name, int(count)] for name, count in areas], hovertemplate=hover,
    ))
    if points:
        figure.add_trace(go.Scattergeo(
            lat=[PLACE_POINTS[name][0] for name, _ in points], lon=[PLACE_POINTS[name][1] for name, _ in points], mode="markers",
            marker={"size": 9, "color": [round(math.log10(count), 3) for _, count in points], "coloraxis": "coloraxis", "line": {"color": "#ffffff", "width": 1}},
            customdata=[[name, int(count)] for name, count in points], hovertemplate=hover,
        ))
    figure.update_layout(showlegend=False, coloraxis={
        "cmin": 0, "cmax": max(top, 0.5), "colorscale": [[0, "#d9efe9"], [0.35, "#8fcabb"], [0.7, "#2f8577"], [1, "#083f3b"]], "showscale": len(counts) > 1,
        "colorbar": {"title": {"text": "Genomes"}, "tickvals": powers, "ticktext": [f"{10 ** power:,}" for power in powers], "len": 0.7, "thickness": 12, "outlinewidth": 0},
    })
    figure.update_geos(projection_type="natural earth", showframe=False, showcoastlines=False, showcountries=True, countrycolor="#ffffff", countrywidth=0.5,
                       showland=True, landcolor="#e6ebe9", showocean=False, showlakes=False, bgcolor="rgba(0,0,0,0)", lataxis_range=[-58, 85])
    figure.update_layout(title={"text": title}, height=500)
    style(figure)
    figure.update_layout(margin={"l": 0, "r": 0, "t": 6, "b": 6})
    return figure


def long_tail_histogram(values: Any, *, title: str, x_title: str, color: str) -> go.Figure:
    """Counts such as contigs: the last bar holds the largest 1%, so one fragmented assembly does not flatten the chart."""
    numbers = np.asarray(values, dtype=float)
    limit = float(np.floor(np.percentile(numbers, 99))) if len(numbers) else 0.0
    if len(numbers) < 100 or numbers.max() <= 1.5 * limit or limit <= numbers.min():
        return histogram(numbers, title=title, x_title=x_title, color=color)
    figure = histogram(numbers[numbers <= limit], title=title, x_title=x_title, color=color)
    bar = figure.data[0]
    above = int((numbers > limit).sum())
    step = float(bar.width)
    figure.add_trace(go.Bar(
        x=[float(bar.x[-1]) + 2 * step], y=[above], width=step, marker={"color": color, "opacity": 0.45}, text=[f"{above:,}"], textposition="outside", cliponaxis=False,
        hovertemplate=f"{x_title}: more than {_number(limit)}, up to {_number(float(numbers.max()))}<br>Genomes: %{{y:,}}<extra></extra>",
    ))
    figure.add_annotation(x=float(bar.x[-1]) + 2 * step, y=0, yshift=-30, showarrow=False, text=f"over {_number(limit)}", font={"size": 11, "color": MUTED})
    return figure


def usual_range(values: Any) -> tuple[float, float]:
    """Limits that hold nearly all values. A few broken assemblies (2 kb, or 150 Mb) would otherwise flatten a chart."""
    numbers = np.asarray(values, dtype=float)
    low, high = float(numbers.min()), float(numbers.max())
    if len(numbers) < 200:
        return low, high
    inner_low, inner_high = (float(value) for value in np.percentile(numbers, [0.1, 99.9]))
    margin = 0.25 * max(inner_high - inner_low, 1.0)
    return max(low, inner_low - margin), min(high, inner_high + margin)


def core_histogram(values: Any, *, title: str, x_title: str, color: str) -> go.Figure:
    """The usual range in detail, with one pale bar on each side for the genomes far outside it."""
    numbers = np.asarray(values, dtype=float)
    low, high = usual_range(numbers)
    figure = histogram(numbers[(numbers >= low) & (numbers <= high)], title=title, x_title=x_title, color=color)
    bar = figure.data[0]
    step = float(bar.width)
    for count, place, limit, word in ((int((numbers < low).sum()), float(bar.x[0]) - 2 * step, low, "under"), (int((numbers > high).sum()), float(bar.x[-1]) + 2 * step, high, "over")):
        if count:
            rounded = round(limit)
            short = f"{rounded / 1e6:.1f}M" if rounded >= 1e6 else f"{rounded:,}"
            figure.add_trace(go.Bar(
                x=[place], y=[count], width=step, marker={"color": color, "opacity": 0.45}, text=[f"{count:,}"], textposition="outside", cliponaxis=False,
                hovertemplate=f"{x_title}: {word} {rounded:,}<br>Genomes: %{{y:,}}<extra></extra>",
            ))
            figure.add_annotation(x=place, y=0, yshift=-30, showarrow=False, text=f"{word} {short}", font={"size": 11, "color": MUTED})
    figure.update_yaxes(range=[0, max(figure.data[0].y) * 1.08])
    return figure


def add_yearly_median(figure: go.Figure, frame: pd.DataFrame, field: str, color: str) -> go.Figure:
    """The middle value of each year with at least five genomes."""
    groups = frame.groupby("Year")[field].agg(["median", "size"])
    groups = groups[groups["size"] >= 5]
    if len(groups) >= 2:
        figure.add_trace(go.Scatter(
            x=[int(year) for year in groups.index], y=[float(value) for value in groups["median"]], mode="lines+markers", name="Yearly median", showlegend=False,
            line={"color": INK, "width": 2}, marker={"size": 5, "color": INK}, customdata=[int(size) for size in groups["size"]],
            hovertemplate="%{x}<br>Median: %{y:,}<br>Genomes: %{customdata:,}<extra>Yearly median</extra>",
        ))
    return figure
