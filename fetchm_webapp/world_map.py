"""The small world map and the group tiles of the home page, drawn from the counts of all genomes.

static/world_map.json holds one outline per country in the Natural Earth projection,
made from the same public-domain shapes as the report maps, and a point for places too small to draw.
"""

from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path
from typing import Any

from report_explore import NOT_GIVEN, Index

SHAPES = Path(__file__).with_name("static") / "world_map.json"
STEPS = ["1 to 9", "10 to 99", "100 to 999", "1,000 to 9,999", "10,000 to 99,999", "100,000 or more"]
# name on the tile, picture, field and label it leads to
GROUPS = [
    ("Human", "human", "category", "Human"),
    ("Animal", "animal", "category", "Animal"),
    ("Food", "food", "category", "Food"),
    ("Plant", "plant", "category", "Plant"),
    ("Sea and coast", "sea", "source", "marine/coastal environment"),
    ("Fresh water", "water", "source", "freshwater/inland water"),
    ("Soil", "soil", "source", "soil/terrestrial environment"),
    ("Wastewater", "wastewater", "source", "wastewater/organic waste"),
]


@lru_cache(maxsize=1)
def shapes() -> dict[str, Any]:
    return json.loads(SHAPES.read_text(encoding="utf-8"))


def step(count: int) -> int:
    """0 for no genome, then one step for each power of ten."""
    return min(len(STEPS), len(str(count))) if count > 0 else 0


@lru_cache(maxsize=2)
def picture(index: Index) -> dict[str, Any]:
    """Everything the home page draws. The index is kept in memory, so this is worked out once per data release."""
    drawn = shapes()
    counts = dict(index.counts("country"))
    missing = counts.pop(NOT_GIVEN, 0)
    areas = []
    for shape in drawn["shapes"].values():
        name = max(shape["names"], key=lambda item: counts.get(item, 0), default="")
        count = counts.get(name, 0)
        areas.append({"d": shape["d"], "name": name if count else "", "count": count, "step": step(count)})
    points = [{"x": x, "y": y, "name": name, "count": counts[name], "step": step(counts[name])} for name, (x, y) in drawn["points"].items() if counts.get(name)]
    by_field = {key: dict(index.counts(key)) for key in ("category", "source")}
    groups = [{"name": name, "icon": icon, "field": key, "label": label, "count": by_field[key].get(label, 0)} for name, icon, key, label in GROUPS]
    return {
        "width": drawn["width"], "height": drawn["height"], "areas": areas, "points": points, "steps": STEPS, "total": index.total, "known": index.total - missing,
        "countries": sorted(counts.items()), "groups": [group for group in groups if group["count"]],
    }
