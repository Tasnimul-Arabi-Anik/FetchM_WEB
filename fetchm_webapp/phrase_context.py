"""Resolve multi-word phrases before single-word rule matching.

The context matcher looks for a rule's words anywhere in submitted text, so a
word that changes meaning inside a phrase ("processing plant", "blood stream",
"non-hospital") used to select an unrelated category. These rewrites are used
for matching only. The submitted text is never changed or stored differently.
"""

from __future__ import annotations

import re
from functools import lru_cache

_S = r"[\s_\-]+"


def _rx(pattern: str) -> re.Pattern[str]:
    return re.compile(pattern.replace(" ", _S), re.IGNORECASE)


# Negation only where the negated word is itself a category.
_NEGATED = _rx(r"\bnon (?:hospital|wound)\b")

_REWRITES = (
    (_NEGATED, " "),
    (_rx(r"\b(?:non|not) (?:diseased|sick|ill)\b"), "healthy"),
    # "cf" inside a species name means "compare with", not cystic fibrosis.
    (re.compile(r"\b([A-Z][a-z]+(?:ella|us|um|is|ia|on|as)) cf\.? (?=[a-z]+(?:ii|us|um|ensis|ata|oides)\b)"), r"\1 "),
    (_rx(r"\bblood stream\b"), "bloodstream"),
    (_rx(r"\bmid stream\b"), "midstream"),
    (_rx(r"\b(ear|auditory|birth|cervical|teat|anal|root|spinal) canal\b"), r"\1"),
    (_rx(r"\bbrain stem\b"), "brain"),
    (_rx(r"\bstem cells?\b"), "cells"),
    (_rx(r"\b(?:alkaline |buffered )?peptone water\b"), "enrichment medium"),
    (_rx(r"\bfood(?: producing)? animals?\b"), "animal"),
    (re.compile(r"\bfood[\s_\-]*(?:borne|poisoning)\b", re.IGNORECASE), "illness"),
    # Urine drawn through a catheter is urine; "urine catheter" alone may be the device.
    (_rx(r"\bcatheter(?:i[sz]ed)? urine\b"), "urine"),
    (re.compile(r"\burine\b[\s,_\-]*(?:sample[\s,_\-]*)?(?:collected[\s_\-]+)?(?:from|by|via|through|bij gebruik)\b[^;|/]*\bcatheter\w*", re.IGNORECASE), "urine"),
    (re.compile(r"\burine[\s_\-]*catheter[\s_\-]*\((?:indwelling|straight|intermittent)\)", re.IGNORECASE), "urine"),
    (re.compile(r"\bfluid[\s_\-]*\(body\)[\s_\-]*(?=sputum)", re.IGNORECASE), ""),
    (_rx(r"\bdairy (cows?|cattle|cal(?:f|ves)|heifers?|herds?|bulls?|barns?)\b"), r"\1"),
)

_FOOD = r"(?:food|meat|beef|pork|poultry|chicken|turkey|fish|salmon|seafood|dairy|milk|cheese|egg|produce)"
_FOOD_FACILITY = _rx(
    rf"\b{_FOOD} (?:(?:processing|packing|production|manufacturing|cook|slaughter) )(?:plant|facility|factory|environment)s?\b"
    rf"|\b{_FOOD} factor(?:y|ies)\b"
)
_FACILITY_PLANT = _rx(
    r"\b(processing|packing|treatment|slaughter|slaughtering|manufacturing|cook|power|production|bottling|"
    r"rendering|purification|desalination|filtration|recycling|pharmaceutical|industrial) plants?\b"
)
_FOOD_MATERIAL = re.compile(
    r"\b(?:carcass(?:es)?|rinse|meats?|breasts?|fillets?|ground|minced|comminuted|raw(?! side)|product|liver|skin|feces|faeces|"
    r"fecal|faecal|cecal|caecal|cecum|caecum|intestin\w*|cloacal|blood|tissue|wastewater|sewage|effluent|water)\b",
    re.IGNORECASE,
)
_SITE_SPECIMEN = re.compile(r"\b(?:drains?|sinks?|swabs?|sponges?|environmental|contact surfaces?)\b", re.IGNORECASE)
_AQUATIC_ANIMAL = _rx(
    r"\b(?:marine|freshwater|fresh water|seawater) (fish|oysters?|shrimps?|prawns?|crabs?|mussels?|clams?|food)\b"
)


def _words(value: object) -> str:
    return str(value or "").replace("_", " ")


def food_facility_specimen(value: object) -> str:
    """Text left after the plant's name when it says what was sampled, otherwise ''."""
    rest = _FOOD_FACILITY.sub(" ", _words(value))
    return rest if _FOOD_MATERIAL.search(rest) or _SITE_SPECIMEN.search(rest) else ""


def drop_negated(value: object) -> str:
    return _NEGATED.sub(" ", str(value or ""))


@lru_cache(maxsize=65536)
def resolve_phrases(text: str) -> str:
    for pattern, replacement in _REWRITES:
        text = pattern.sub(replacement, text)
    if _FOOD_FACILITY.search(text):
        # What was sampled there (a drain, a swab, a carcass) outranks the building.
        rest = food_facility_specimen(text)
        text = rest or _FOOD_FACILITY.sub(
            lambda m: "food processing " + ("environment" if m[0].lower().endswith("environment") else "facility"), text
        )
    text = _FACILITY_PLANT.sub(r"\1 facility", text)
    return re.sub(r"\s+", " ", text).strip()


def is_food_facility(value: object) -> bool:
    """The text names a food plant and no material taken from an animal or product."""
    text = _words(value)
    return bool(_FOOD_FACILITY.search(text)) and not _FOOD_MATERIAL.search(_FOOD_FACILITY.sub(" ", text))


_BODY_CANAL = _rx(r"\b(?:ear|auditory|birth|cervical|teat|anal|root) canal\b")


def is_body_site_phrase(value: object) -> bool:
    text = str(value or "")
    return bool(_BODY_CANAL.search(text) or re.search(r"\bnon[\s_\-]+wound\b", text, re.IGNORECASE))


def without_animal_habitat(text: str) -> str:
    """An aquatic animal or food item is not a sampled water medium."""
    return _AQUATIC_ANIMAL.sub(r"\1", text)


_ONTOLOGY_ID = re.compile(r"\b[A-Za-z]+[:_]\d{5,}")
_NON_ANSWERS = {
    "unknow", "unkown", "unkonwn", "unknwon", "non determined", "not determined", "undetermined", "uncertain",
    "unspecified", "screen", "other", "na", "nd", "n a", "misc", "miscellaneous", "none",
}


def is_not_a_source(value: object, countries: frozenset[str]) -> bool:
    """True for echoed text that names no source: a country, a coordinate or a non-answer."""
    text = str(value or "").strip()
    if _FACILITY_PLANT.fullmatch(text):  # an unspecified plant; echoing it reads as vegetation
        return True
    if _ONTOLOGY_ID.search(text):
        return False  # kept on purpose: a bare code can still be mapped to a term later
    if not re.search(r"[^\W\d_]{2}", text):
        return True
    place = text.split(":", 1)[0].strip().lower()
    # "Turkey" is also a sampled animal, so it is never read as a place here.
    return (place in countries and place != "turkey") or re.sub(r"[^a-z]+", " ", text.lower()).strip() in _NON_ANSWERS
