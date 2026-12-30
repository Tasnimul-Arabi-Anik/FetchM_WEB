"""The country or sea in which submitted coordinates lie.

Used only when the record names no place. Land and up to about 2 km off the coast gives the country, because
shorelines on the map are not exact. Farther out it gives the sea, as submitters do ("Pacific Ocean").
Nothing is guessed: disputed areas, 0/0 and text that is not clearly a latitude and a longitude give no place.
"""

from __future__ import annotations

import re
from functools import lru_cache
from pathlib import Path
from typing import Any, NamedTuple

import numpy as np

SHAPES = Path(__file__).resolve().parent / "standardization" / "place_shapes.npz"
COAST_KM = 2.0
_KM_PER_DEGREE = 111.2
# The map gives Crimea to one side. The site names no country there.
_NO_COUNTRY = ((44.3, 46.25, 32.4, 36.7),)

_UNNAMED = (
    (-19.3, -18.8, -170.1, -169.7, "Pacific Ocean"), (10.2, 10.4, -109.35, -109.1, "Pacific Ocean"), (-25.2, -23.8, -131.0, -124.5, "Pacific Ocean"),  # Niue, Clipperton, Pitcairn
    (69.0, 71.6, -54.5, -50.0, "Greenland"),
)

SEAS = frozenset({
    "Pacific Ocean", "Atlantic Ocean", "Indian Ocean", "Arctic Ocean", "Southern Ocean", "Mediterranean Sea", "Baltic Sea", "North Sea", "Tasman Sea",
})

_NUMBER = r"([-+]?\d{1,3}(?:\.\d+)?)"
_UNIT = r"\s*(?:°|º|\ufffd|deg(?:rees)?\.?|dd)?\s*"
_FORMS = (
    re.compile(rf"\s*{_NUMBER}{_UNIT}([NS]?)\s*[,;/ ]?\s*(?<=[\s,;/°ºNS]){_NUMBER}{_UNIT}([EW]?)\s*", re.IGNORECASE),
    re.compile(rf"\s*(?P<ns>[NS])\s*{_NUMBER}{_UNIT}[,;/ ]?\s*(?P<ew>[EW])\s*{_NUMBER}{_UNIT}\s*", re.IGNORECASE),
)


def read_coordinates(value: Any) -> tuple[float, float] | None:
    """Decimal latitude and longitude, or None when the text is not clearly that."""
    text = "" if value is None else str(value)
    match = _FORMS[0].fullmatch(text)
    if match:
        latitude, north_south, longitude, east_west = match.groups()
    else:
        match = _FORMS[1].fullmatch(text)
        if not match:
            return None
        north_south, latitude, east_west, longitude = match.groups()
    if bool(north_south) != bool(east_west):
        return None
    north, east = float(latitude), float(longitude)
    if north_south.upper() == "S":
        north = -abs(north)
    if east_west.upper() == "W":
        east = -abs(east)
    # Whole numbers alone can be anything, and 0/0 stands for "not known".
    if not -90 <= north <= 90 or not -180 <= east <= 180 or (abs(north) < 0.01 and abs(east) < 0.01):
        return None
    if "." not in latitude and "." not in longitude and not north_south:
        return None
    return north, east


class _Shapes(NamedTuple):
    rings: list[np.ndarray]
    owners: np.ndarray
    names: np.ndarray
    sea: np.ndarray
    boxes: np.ndarray


@lru_cache(maxsize=1)
def _shapes() -> _Shapes:
    with np.load(SHAPES) as stored:
        starts, points = stored["starts"], stored["points"].astype("float64")
        rings = [points[start:end] for start, end in zip(starts[:-1], starts[1:])]
        boxes = np.array([(*ring.min(axis=0), *ring.max(axis=0)) for ring in rings])
        return _Shapes(rings, stored["owners"], stored["names"], stored["sea"], boxes)


def _crosses(ring: np.ndarray, x: float, y: float) -> bool:
    """Whether a ray to the east crosses the ring an odd number of times."""
    x1, y1, x2, y2 = ring[:-1, 0], ring[:-1, 1], ring[1:, 0], ring[1:, 1]
    spans = (y1 > y) != (y2 > y)
    if not spans.any():
        return False
    x1, y1, x2, y2 = x1[spans], y1[spans], x2[spans], y2[spans]
    return bool(np.count_nonzero(x < x1 + (y - y1) * (x2 - x1) / (y2 - y1)) % 2)


def _distance_km(ring: np.ndarray, x: float, y: float) -> float:
    scale = np.array([np.cos(np.radians(y)) * _KM_PER_DEGREE, _KM_PER_DEGREE])
    start = (ring[:-1] - (x, y)) * scale
    step = np.diff(ring, axis=0) * scale
    length = np.maximum((step**2).sum(axis=1), 1e-12)
    along = np.clip(-(start * step).sum(axis=1) / length, 0, 1)
    return float(np.sqrt(((start + along[:, None] * step) ** 2).sum(axis=1).min()))


@lru_cache(maxsize=200_000)
def place_at(north: float, east: float) -> str:
    """Country or sea at a point, or "" when none can be named."""
    if any(south <= north <= top and west <= east <= right for south, top, west, right in _NO_COUNTRY):
        return ""
    shapes = _shapes()
    boxes = shapes.boxes
    inside = np.flatnonzero((boxes[:, 0] <= east) & (east <= boxes[:, 2]) & (boxes[:, 1] <= north) & (north <= boxes[:, 3]))
    odd: dict[int, bool] = {}
    for index in inside:
        owner = int(shapes.owners[index])
        odd[owner] = odd.get(owner, False) != _crosses(shapes.rings[index], east, north)
    found = [owner for owner, is_in in odd.items() if is_in]
    land = [owner for owner in found if not shapes.sea[owner]]
    unnamed = next((name for south, top, west, right, name in _UNNAMED if south <= north <= top and west <= east <= right), "")
    if land:
        return str(shapes.names[land[0]]) or unnamed
    margin_y = COAST_KM / _KM_PER_DEGREE
    margin_x = margin_y / max(float(np.cos(np.radians(north))), 0.01)
    near = np.flatnonzero(
        (boxes[:, 0] - margin_x <= east) & (east <= boxes[:, 2] + margin_x) & (boxes[:, 1] - margin_y <= north) & (north <= boxes[:, 3] + margin_y)
        & ~shapes.sea[shapes.owners]
    )
    nearest = min(((_distance_km(shapes.rings[index], east, north), int(shapes.owners[index])) for index in near), default=(COAST_KM + 1, -1))
    if nearest[0] <= COAST_KM:
        return str(shapes.names[nearest[1]]) or unnamed
    # Small islands that are nobody's country on this site, and two fjords that the map leaves without a name.
    return next((str(shapes.names[owner]) for owner in found), "") or unnamed


def place_from_coordinates(value: Any) -> str:
    point = read_coordinates(value)
    return place_at(*point) if point else ""


@lru_cache(maxsize=400)
def _rings_of(country: str) -> tuple[int, ...]:
    shapes = _shapes()
    return tuple(index for index, owner in enumerate(shapes.owners) if str(shapes.names[owner]) == country)


@lru_cache(maxsize=200_000)
def distance_to(country: str, north: float, east: float) -> float | None:
    """Kilometres from a point to a country or sea, 0 inside it, None when the map does not have it."""
    if place_at(north, east) == country:
        return 0.0
    shapes = _shapes()
    return min((_distance_km(shapes.rings[index], east, north) for index in _rings_of(country)), default=None)
