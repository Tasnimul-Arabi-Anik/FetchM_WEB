"""Isolation Source text no rule recognises, and the clinical / host-associated split.

Unrecognised text used to be copied into Isolation_Source_SD as if it were a
category. It is now looked up, by exact value only, in a reviewed list. Text
that is not on the list is left blank with the method "needs_review". The
submitted text always stays in Isolation Source.

The same list fills sources that earlier steps left blank although the text
says something ("human gut metagenome"), and a source that rests only on how
the bacterium was grown ("cell culture") is not treated as clinical.
"""

from __future__ import annotations

import csv
import re
from functools import lru_cache
from pathlib import Path
from typing import Any, Mapping

from controlled_lookup import category_key

RULES_FILE = "isolation_source_reviewed_values.csv"
FILL_COLUMNS = ("Isolation_Source_SD", "Sample_Type_SD", "Isolation_Site_SD", "Environment_Medium_SD", "Environment_Broad_Scale_SD")
_PATH = Path(__file__).with_name("standardization") / RULES_FILE

COMBINED = "clinical/host-associated material"
HOST_ASSOCIATED = "host-associated material"

# Words that show an animal was sampled because it was, or might be, ill.
_CLINICAL_WORDS = re.compile(
    r"\b(?:clinic\w*|diagnos\w*|patients?|infect\w*|disease[ds]?|sick|ill|illness|necrops\w*|autops\w*|post[ -]?mortem|cadavers?|caries|o?edema\w*|draining tract|exudates?|effusions?|lesions?|"
    r"abscess\w*|pus|wounds?|ulcers?|mastiti[sc]\w*|otitis|pneumonia|pyoderma|dermatitis|metritis|pyometra|cystitis|enteritis|"
    r"septic\w*|sepsis|bacter(?:a)?emia|diarrh\w*|scours|abort\w*|dead|died|death|mortality|moribund|outbreak|biops\w*|"
    r"veterinary|hospital\w*|surg\w*|urinary tract|uti|colibacillosis|arthritis|peritonitis|omphalitis)\b"
)
_CLINICAL_SAMPLES = {"pus", "abscess", "wound swab", "urine", "clinical sample", "clinical material", "cerebrospinal fluid"}
# A Host Disease entry counts as evidence unless it says healthy, is empty or is not a disease.
_NOT_A_DISEASE = re.compile(
    r"\b(?:healthy|none|no|not|non|nil|normal|unknown|unk\w*|missing|n/?a|absent|control|carri\w*|coloni\w*|asymptomatic|commensal|"
    r"land animals?|meat|food|fish|poultry|environment\w*|animals?|wild|faeces|feces|swab|screening|surveillance|monitoring|monitor|uncertain|restricted)\b"
)
_NEGATED = re.compile(r"\b(?:non|not|no|without)[ -](?:clinical|diseased|infect\w*|sick|ill)\b|\bclinically (?:healthy|normal)\b|\bhealthy\b|\basymptomatic\b|\bnon ?diseased\b")


@lru_cache(maxsize=1)
def reviewed_values() -> dict[str, dict[str, str]]:
    if not _PATH.exists():
        return {}
    rules: dict[str, dict[str, str]] = {}
    with _PATH.open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            key = category_key(row["lookup_key"])
            if key in rules:
                raise ValueError(f"Duplicate reviewed Isolation Source value: {key}")
            if row["decision"] not in {"map", "leave_blank"}:
                raise ValueError(f"Unknown decision for {key}: {row['decision']}")
            rules[key] = row
    return rules


def review_unrecognised(value: Any) -> tuple[dict[str, str], str]:
    """Return the labels to use and the method that explains them."""
    rule = reviewed_values().get(category_key(value))
    if rule is None:
        return {}, "needs_review"
    if rule["decision"] == "leave_blank":
        return {}, "reviewed_not_a_source"
    return {column: rule[column] for column in FILL_COLUMNS if rule[column]}, "reviewed_value"


def split_clinical(source: str, *, host: str, phylum: str = "", disease: str, health: str, sample_type: str, evidence: list[Any], submitted_disease: Any = "") -> str:
    """Animal samples are clinical only when something submitted says so."""
    if source != COMBINED or not host or host.strip().lower().startswith("homo sapiens"):
        return source
    if phylum == "Streptophyta":
        return "plant-associated material"
    if disease and disease != "healthy/no disease reported" or health == "diseased":
        return source
    stated = str(submitted_disease or "").strip().lower()
    if re.search(r"[a-z]{3}", stated) and not _NOT_A_DISEASE.search(stated):
        return source
    text = " ; ".join(str(value).lower().replace("_", " ") for value in evidence if value)
    if _CLINICAL_WORDS.search(_NEGATED.sub(" ", text)):
        return source
    return source if sample_type in _CLINICAL_SAMPLES else HOST_ASSOCIATED


_ECHO_METHODS = {"standardizer", "original", "semantic_phase2a_canonical_apply"}
# How the bacterium was grown or handled; says nothing about where it came from.
_LABORATORY_FORMS = {
    "culture", "cell culture", "pure/single culture", "mixed culture", "bacterial culture", "microbial culture", "laboratory culture",
    "microbial isolate", "single cell", "dna extract", "enrichment culture",
}
# Text made only of these words is about handling, so there is nothing to review.
_LABORATORY_WORDS = re.compile(
    r"\b(?:pure|single|mixed|cell|cells|bacteri\w*|microb\w*|lab|laboratory|cultur\w*|isolat\w*|strains?|colon(?:y|ies)|samples?|clones?|dna|extract|"
    r"missing|unknown|not|applicable|available|collected|provided|none|na|n/a|other|of|and|the|a|from|in|amplified|by|mda|specimen|organism)\b|[^a-z]"
)
_SPECIMEN_TEXT = re.compile(
    r"\b(?:fa?ec(?:es|al)|faecal|stools?|blood|bacter(?:a)?emia|urine|sputum|saliva|c(?:a)?ec(?:um|al|a)|gut|intestin\w*|rumen|ruminal|"
    r"(?:rectal|cloacal|vaginal|nasal|nose|oral|throat|anal)(?: \w+)? swabs?)\b"
)
_SPECIMEN_TYPES = {
    "feces/stool", "blood", "urine", "sputum", "saliva", "gut content", "rectal swab", "cloacal swab", "vaginal swab", "nasal swab",
    "rectal/cloacal/perianal swab", "cloacal sample", "bronchoalveolar lavage fluid",
}
_NOT_A_SPECIMEN_TEXT = re.compile(r"\b(?:blood (?:sausage|meal|agar|worm)|reactor|bioreactor|digester|environment\w*|water|soil|sewage|compost|in vitro)\b")
_HOST_TEXT = re.compile(r"\b(?:swabs?|wounds?|tissue|aspirate|lavage|fluid|patients?|clinic\w*|human|skin|lungs?|trache\w*|nas\w*|throat|biops\w*|milk|meat|"
    r"tongue|gingiva\w*|\w*gingival|plaque|buccal|palate|tonsils?|mouth|teeth|tooth|introitus|vagina\w*|fornix|cervi\w*|crease|fossa|ears?|eyes?|hair|hands?|"
    r"palms?|mucos\w*|abscess|pus|bile|joint|bones?|ulcers?|organs?|liver|spleen|kidney|brain|heart|lymph\w*|airway|respiratory|hosts?|infect\w*|disease\w*)\b")
_SPECIMENS = {"feces/stool", "blood", "urine", "sputum", "gut content"}


def _set(row: dict[str, Any], column: str, value: str, method: str, broad: Any, ontology_ids: Mapping[str, str]) -> None:
    row[column] = value
    row[f"{column}_Broad"] = broad(value)
    row[f"{column}_Detail"] = value
    row[f"{column}_Method"] = method
    row[column.removesuffix("_SD") + "_Ontology_ID"] = ontology_ids.get(value, "")


def finalize_isolation_source(row: dict[str, Any], *, broad: Any, ontology_ids: Mapping[str, str]) -> bool:
    """Review echoed text and split the clinical category in place. True when another field was filled."""
    source = str(row.get("Isolation_Source_SD") or "").strip()
    filled = False
    raw = str(row.get("Isolation Source") or "").strip()
    raw_text = re.sub(r"[_\s]+", " ", raw.lower())
    sample_type = str(row.get("Sample_Type_SD") or "").strip()
    submitted = {category_key(row.get(column)) for column in ("Isolation Source", "Isolation Site", "Host") if row.get(column)}
    method = str(row.get("Isolation_Source_SD_Method") or "")
    if source and method in _ECHO_METHODS and category_key(source) in submitted and source not in {COMBINED, HOST_ASSOCIATED}:
        labels, method = review_unrecognised(source)
        _set(row, "Isolation_Source_SD", labels.get("Isolation_Source_SD", ""), method, broad, ontology_ids)
        for column in FILL_COLUMNS[1:]:
            # Fill a field only when nothing else submitted has set it.
            if labels.get(column) and not str(row.get(column) or "").strip():
                _set(row, column, labels[column], method, broad, ontology_ids)
                filled = True
        source = str(row.get("Isolation_Source_SD") or "")
    if (
        source == COMBINED
        and row.get("Isolation_Source_SD_Method") == "sample_context_router"
        and sample_type.lower() in _LABORATORY_FORMS
        and not any(str(row.get(column) or "").strip() for column in ("Host_SD", "Isolation_Site_SD", "Host_Disease_SD"))
        and not (_SPECIMEN_TEXT.search(raw_text) or _HOST_TEXT.search(raw_text))
    ):
        source = ""
        _set(row, "Isolation_Source_SD", "", "laboratory_form_is_not_a_source", broad, ontology_ids)
    if not source:
        rule = reviewed_values().get(category_key(raw)) if raw else None
        if rule is not None and rule["decision"] == "map" and rule["Isolation_Source_SD"]:
            labels, method = review_unrecognised(raw)
        elif sample_type in _SPECIMEN_TYPES and _SPECIMEN_TEXT.search(raw_text) and not _NOT_A_SPECIMEN_TEXT.search(raw_text):
            labels, method = {"Isolation_Source_SD": COMBINED}, "specimen_router"
        else:
            if row.get("Isolation_Source_SD_Method") == "laboratory_form_is_not_a_source" and _LABORATORY_WORDS.sub("", raw_text):
                row["Isolation_Source_SD_Method"] = "needs_review"
            return filled
        source = labels["Isolation_Source_SD"]
        _set(row, "Isolation_Source_SD", source, method, broad, ontology_ids)
        for column in FILL_COLUMNS[1:]:
            if labels.get(column) and not str(row.get(column) or "").strip():
                _set(row, column, labels[column], method, broad, ontology_ids)
                filled = True
    if source in _SPECIMENS:
        # A specimen name belongs in Sample_Type_SD; its source is the host.
        if not str(row.get("Sample_Type_SD") or "").strip():
            _set(row, "Sample_Type_SD", source, "specimen_router", broad, ontology_ids)
            filled = True
        _set(row, "Isolation_Source_SD", COMBINED, "specimen_router", broad, ontology_ids)
    before = str(row.get("Isolation_Source_SD") or "")
    after = split_clinical(
        before,
        host=str(row.get("Host_SD") or ""),
        phylum=str(row.get("Host_Phylum") or ""),
        disease=str(row.get("Host_Disease_SD") or ""),
        health=str(row.get("Host_Health_State_SD") or ""),
        sample_type=str(row.get("Sample_Type_SD") or ""),
        submitted_disease=row.get("Host Disease"),
        evidence=[row.get(column) for column in (
            "Isolation Source", "Sample Type", "Host Health State", "Host Disease", "BioSample Host Disease",
            "BioSample Disease", "BioSample Study Disease", "BioSample Disease State", "BioSample Host Health State",
        )],
    )
    if after != before:
        _set(row, "Isolation_Source_SD", after, "clinical_evidence_split", broad, ontology_ids)
    return filled
