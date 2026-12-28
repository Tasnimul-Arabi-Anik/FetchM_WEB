"""Effective keys for controlled metadata rules, shared by the loader and QA."""

from __future__ import annotations

import re
from collections import defaultdict
from typing import Any, Iterable, Mapping

LOOKUP_POLICY = "controlled-qualifiers-v12"

STANDARDIZATION_SPELLING_CORRECTIONS = {
    "homo sapines": "homo sapiens",
    "homo sapien": "homo sapiens",
    "homosapien": "homo sapiens",
    "homosapiens": "homo sapiens",
    "homo-sapiens": "homo sapiens",
    "sus scofa": "sus scrofa",
    "sus scofa domesticus": "sus scrofa domesticus",
    "e coli": "escherichia coli",
    "e. coli": "escherichia coli",
    "faeces": "feces",
    "faecal": "fecal",
    "waste water": "wastewater",
    "sea water": "seawater",
    "fresh water": "freshwater",
}

HOST_ONLY_SAMPLE_TYPE_TERMS = {
    "human",
    "patient",
    "people",
    "animal",
    "mammal",
    "bird",
    "poultry",
    "cattle",
    "cow",
    "pig",
    "swine",
    "chicken",
    "broiler",
    "fish",
    "plant",
    "bacteria",
    "organism",
    "host",
    "whole organism",
}

SAMPLE_TYPE_MATERIAL_PATTERN = re.compile(
    r"\b("
    r"blood|feces|faeces|fecal|faecal|stool|urine|sputum|swab|tissue|milk|meat|gut|saliva|"
    r"biopsy|lavage|fluid|pus|abscess|wound|skin|nasal|rectal|oral|vaginal|manure|carcass|"
    r"cecal|caecal|intestine|intestinal|lung|liver|kidney|spleen|brain|placenta"
    r")\b",
    re.IGNORECASE,
)


def category_key(value: Any) -> str:
    """Fold punctuation, not the words inside it (including nested qualifiers)."""
    text = re.sub(r"[^a-z0-9.]+", " ", str(value or "").lower()).strip()
    return STANDARDIZATION_SPELLING_CORRECTIONS.get(text, text)


def sample_type_rule_is_host_only(synonym: Any, proposed_value: Any) -> bool:
    proposed = category_key(proposed_value)
    source = category_key(synonym)
    if proposed not in HOST_ONLY_SAMPLE_TYPE_TERMS:
        return False
    return not SAMPLE_TYPE_MATERIAL_PATTERN.search(source)


def category_value(row: Mapping[str, str]) -> str:
    return (row.get("category") or row.get("proposed_value") or "").strip()


def rule_groups(rows: Iterable[dict[str, str]]) -> dict[tuple[str, str], list[tuple[int, dict[str, str]]]]:
    # source_column is evidence, not a namespace in the runtime dictionaries.
    groups = defaultdict(list)
    for line, row in enumerate(rows, 2):
        if (row.get("status") or "approved").strip().lower() not in {"active", "approved"}:
            continue
        key = category_key(row.get("synonym") or row.get("original_value") or row.get("normalized_value"))
        destination = (row.get("destination") or "").strip()
        if not key or not category_value(row) or not destination:
            continue
        if destination == "Sample_Type_SD" and sample_type_rule_is_host_only(key, category_value(row)):
            continue
        groups[destination, key].append((line, row))
    return dict(groups)


def duplicate_rule(entries: list[tuple[int, dict[str, str]]]) -> bool:
    """Distinct aliases or source evidence for the same mapping are not duplicates."""
    return len(entries) > len({
        (row.get("source_column"), row.get("synonym") or row.get("original_value"), category_value(row))
        for _, row in entries
    })


def checked_categories(rows: Iterable[dict[str, str]]) -> dict[tuple[str, str], str]:
    categories = {}
    for key, entries in sorted(rule_groups(rows).items()):
        values = {category_value(row) for _, row in entries}
        if len(values) != 1:
            lines = [n for n, _ in entries]
            raise ValueError(f"Conflicting controlled categories for {key} at rows {lines}: {sorted(values)}")
        categories[key] = values.pop()
    return categories
