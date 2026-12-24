"""Taxon search over a list held in memory.

Finds names by any part, short names ("E. coli"), earlier names ("Clostridium difficile")
and names with a typing mistake ("Salmonela"). The list is read once per snapshot.
"""

from __future__ import annotations

import csv
import re
import threading
from pathlib import Path
from typing import Any, Callable, NamedTuple

from rapidfuzz import fuzz, process

RANKS = ("genus", "species", "family", "order", "class", "phylum")
_SHORT = re.compile(r"^([a-z])\.?\s+([a-z]{2,}.*)$")
_PLACEHOLDER = re.compile(r"\bsp\.|\bbacterium\b|uncultured|unclassified|metagenome|[()\[\]\d]", re.I)


class Taxon(NamedTuple):
    name: str
    rank: str
    genomes: int
    lower: str
    placeholder: bool


class Hit(NamedTuple):
    taxon: Taxon
    note: str


def read_other_names(path: Path) -> dict[str, str]:
    with path.open(encoding="utf-8", newline="") as handle:
        return {row["other_name"]: row["current_name"] for row in csv.DictReader(handle)}


class TaxonList:
    def __init__(self, rows: list[tuple[str, str, int]], other_names: dict[str, str]):
        self.taxa = sorted((Taxon(name, rank, int(genomes), name.lower(), bool(_PLACEHOLDER.search(name))) for name, rank, genomes in rows if name), key=lambda taxon: (-taxon.genomes, taxon.name))
        self.by_name = {}
        for taxon in self.taxa:
            self.by_name.setdefault(taxon.lower, taxon)
        self.other_names = [(old.lower(), old, self.by_name[new.lower()]) for old, new in other_names.items() if new.lower() in self.by_name]
        # A typing mistake is looked for among named taxa only, once per name.
        self.named = {lower: taxon for lower, taxon in self.by_name.items() if not taxon.placeholder}

    def _order(self, taxon: Taxon, group: int) -> tuple:
        return group, taxon.placeholder, RANKS.index(taxon.rank), -taxon.genomes, taxon.lower

    def search(self, query: str, limit: int = 20) -> list[Hit]:
        text = " ".join(query.lower().replace("_", " ").split())
        if len(text) < 2:
            return []
        found: dict[tuple[str, str], tuple[tuple, Hit]] = {}

        def add(taxon: Taxon, group: int, note: str = "") -> None:
            key = (taxon.rank, taxon.lower)
            order = self._order(taxon, group)
            if key not in found or order < found[key][0]:
                found[key] = (order, Hit(taxon, note))

        for taxon in self.taxa:
            if text in taxon.lower:
                add(taxon, 0 if taxon.lower == text else 1 if taxon.lower.startswith(text) else 3)
        if short := _SHORT.match(text):
            letter, rest = short.groups()
            for taxon in self.taxa:
                if taxon.rank == "species" and taxon.lower.startswith(letter) and taxon.lower.partition(" ")[2].startswith(rest):
                    add(taxon, 1)
        for lower, old, taxon in self.other_names:
            if lower == text or (len(text) >= 4 and lower.startswith(text)):
                add(taxon, 0 if lower == text else 2, f"Also known as {old}")
        if not any(order[0] <= 2 for order, _ in found.values()) and len(text) >= 4:
            for lower, score, _ in process.extract(text, self.named.keys(), scorer=fuzz.ratio, limit=8, score_cutoff=78):
                add(self.named[lower], 2 if score >= 88 else 4, "Similar name")
        return [hit for _, hit in sorted(found.values(), key=lambda item: item[0])[:limit]]


_cached: tuple[str, TaxonList] | None = None
_lock = threading.Lock()


def taxon_list(snapshot_id: str, read_rows: Callable[[], list[tuple[str, str, int]]], names_path: Path) -> TaxonList:
    """The list of a snapshot; its genomes do not change once it is active."""
    global _cached
    if _cached is None or _cached[0] != snapshot_id:
        with _lock:
            if _cached is None or _cached[0] != snapshot_id:
                _cached = (snapshot_id, TaxonList(read_rows(), read_other_names(names_path)))
    return _cached[1]
