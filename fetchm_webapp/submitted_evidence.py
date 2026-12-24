"""Where a genome came from when no isolation source or host was given in words.

NCBI records often answer this in another field: Source Type ("human", "food"),
the IFSAC food category, the metagenome a genome was assembled from, the
environment fields, or the sample package the submitter chose. Each answer here
names the field it rests on, and is used only when nothing more direct exists.
"""

from __future__ import annotations

import re
from typing import Any, Mapping

_BODY = (
    r"(?:gut|gastrointestinal|intestin\w*|digestive|f(?:a)?eces|f(?:a)?ecal|stool|c(?:a)?ec\w*|colon|rumen|rectal|cloaca\w*|oral|mouth|saliva|dental|skin|nasal|nasopharyn\w*|"
    r"respiratory|lung|airway|vagina\w*|urogenital|urin\w*|milk|blood|wound|tissue|digesta|chyme)"
)
_ANIMALS = (
    r"(?:human|homo sapiens|mouse|mice|murine|mus musculus|rat|pig|swine|porcine|sus scrofa|cattle|cow|bovine|bos taurus|dairy cow|chicken|gallus gallus|turkey|duck|goose|sheep|ovine|goat|"
    r"horse|equine|dog|canine|cat|feline|rabbit|camel|yak|buffalo|deer|honey ?bee|macaque|monkey|chimpanzee|gorilla|panda|bat|koala|zebrafish)"
)
_ANIMAL_BODY = re.compile(rf"\b({_ANIMALS})s?'?s?\b(?: \w+)? {_BODY}\b|\b{_BODY}\b (?:\w+ )?(?:of|from) (?:an? |the )?({_ANIMALS})s?\b")
_NAMED_ANIMAL = re.compile(rf"(?:the )?({_ANIMALS})s?(?: \\([^)]*\\)| domestic\w*)?")
_ENVIRONMENT_FIELDS = ("Environment Medium", "Environment (Local Scale)", "Environment (Broad Scale)")
# "Faecal sample from Koala, Phascolarctos cinereus"
_SCIENTIFIC_NAME = re.compile(r"(?:^|[,:(] ?|\bfrom |\bof )([A-Z][a-z]{2,} [a-z]{4,}(?: [a-z]{4,})?)\)?$")
_SYMBIONT_OF = re.compile(r"\b(?:endo|ecto|epi)?(?:symbiont|biont|parasite)s? (?:of|from) (?:the )?([A-Z][a-z]{2,}(?: (?!isolate|strain|sp\b)[a-z]{3,})?)")
_HUMAN_HABITAT = re.compile(r"\bhuman[- ](?:associated|host|body|patient|clinical|metagenome)\b|\bhomo sapiens\b|^humans?$|\bpatients?\b")
_NOT_THE_HOST = re.compile(r"\b(?:sewage|waste ?water|sludge|settlement|built|building|impact\w*|waste|water|soil|sediment|environment surface|hospital environment)\b")


def _clean(value: Any) -> str:
    # "feces [ENVO:00002003]" and "Pig digestive system" are compared as plain words.
    text = re.sub(r"[\[(]?\b(?:ENVO|FOODON|UBERON|PO|NCBITaxon|OBI)[:_ ]?\d+[\])]?", " ", str(value or ""), flags=re.I)
    return re.sub(r"[_\s]+", " ", text).strip(" ;,|").lower()


def evidence_method(column: str) -> str:
    """The method recorded for a label that rests on one submitted column."""
    return "submitted_" + re.sub(r"[^a-z]+", "_", column.lower().removeprefix("submitted ")).strip("_")


def scientific_host(row: Mapping[str, Any]) -> tuple[str, str]:
    """A scientific name at the end of the isolation source, or the host in "Wolbachia endosymbiont of Drosophila simulans"."""
    if match := _SCIENTIFIC_NAME.search(str(row.get("Isolation Source") or "").strip()):
        return match[1], "context_scientific_name"
    if match := _SYMBIONT_OF.search(str(row.get("Organism Name") or "")):
        return match[1], "organism_name"
    if match := re.fullmatch(r"([A-Z][a-z]{2,} [a-z]{3,})", str(row.get("Submitted Metagenome Source") or "").strip()):
        return match[1], "submitted_metagenome_source"
    return "", ""


def host_from_evidence(row: Mapping[str, Any]) -> tuple[str, str, str]:
    """A host name to look up, the column that names it and that column's text."""
    source_type = _clean(row.get("Submitted Source Type"))
    if source_type in {"human", "humans", "human clinical", "human, clinical"}:
        return "human", "Submitted Source Type", source_type
    ifsac = _clean(row.get("Submitted IFSAC Category"))
    if source_type == "animal" and re.fullmatch(r"cow|cattle|chicken|turkey|pig|swine|dog|cat|horse|sheep|goat|duck|goose|rabbit", ifsac):
        return ifsac, "Submitted IFSAC Category", ifsac
    if source_type in {"food", "environmental", "animal feed"}:
        return "", "", ""
    for column in ("Submitted Metagenome Source", "Environment Medium", "Environment (Local Scale)", "Environment (Broad Scale)"):
        text = _clean(row.get(column))
        if not text or _NOT_THE_HOST.search(text):
            continue
        if match := _ANIMAL_BODY.search(text):
            return match[1] or match[2], column, text
        if _HUMAN_HABITAT.search(text):
            return "human", column, text
        if column == "Submitted Metagenome Source" and (match := re.fullmatch(rf"({_ANIMALS}) metagenome", text)):
            return match[1], column, text
    fields = {column: _clean(row.get(column)) for column in _ENVIRONMENT_FIELDS}
    if any(re.search(rf"\b{_BODY}\b", text) for text in fields.values()) and not any(_NOT_THE_HOST.search(text) for text in fields.values()):
        for column, text in fields.items():
            if match := _NAMED_ANIMAL.fullmatch(text):
                return match[1], column, text
    package = _clean(row.get("Submitted Package")) if _clean(row.get("Isolation Source")) in {"", "absent", "unknown", "missing"} else ""
    if re.search(r"\.human-(?:gut|oral|skin|vaginal|associated)\b", package):
        return "human", "Submitted Package", package
    return "", "", ""


_IFSAC_FOODS = (
    ("animal feed", re.compile(r"\b(?:animal feed|pet food|pet treats?)\b")),
    ("turkey meat/product", re.compile(r"\bturkey\b")),
    ("poultry meat/product", re.compile(r"\b(?:chicken|poultry|duck|goose|other poultry)\b")),
    ("pork/meat product", re.compile(r"\b(?:pork|swine|pig)\b")),
    ("beef/meat product", re.compile(r"\b(?:beef|cow|cattle)\b")),
    ("meat product", re.compile(r"\b(?:meat|game|lamb|goat|sheep|other animal|companion animal)\b")),
    ("seafood/aquatic food product", re.compile(r"\b(?:mollus[ck]s?|crustaceans?|salmon|trout|tuna|cod|catfish|tilapia|squid|shrimps?|prawns?|oysters?|mussels?|clams?|crabs?|lobsters?|scallops?|fish|shellfish|aquatic animals?|seafood)\b")),
    ("dairy food", re.compile(r"\bdairy\b")),
    ("egg product", re.compile(r"\beggs?\b")),
    ("plant/produce food product", re.compile(
        r"\b(?:vegetables?|fruits?|herbs?|nuts?|seeds?|sprouts?|grains?|beans?|root/underground|fungi|mushrooms?|produce|legumes?|flavou?ring|seasoning|confectionery|oils?|sugars?)\b")),
)
_LIVING = {"turkey meat/product", "poultry meat/product", "pork/meat product", "beef/meat product", "meat product"}


def ifsac_source(category: str, source_type: str) -> str:
    """A source label for an IFSAC category such as "vegetable row crops (leafy)"."""
    if not category or re.search(r"\bclinical/research\b", category):
        return "animal clinical material" if "veterinary" in category else ""
    if category.startswith("environmental") or source_type == "environmental":
        if re.search(r"\b(?:factory|production facility|abattoir|slaughter\w*|restaurant|retail|processing)\b", category):
            return "food processing environment"
        if re.search(r"\b(?:animal housing|farm|pasture|barn)\b", category):
            return "agricultural environment"
        if "animal feed" in category:
            return "animal feed"
        return "water (type not stated)" if "water" in category else "soil/terrestrial environment" if "soil" in category else "environmental material"
    if source_type == "food" and re.search(r"\bmilk\b|\bcheeses?\b|\byogh?urt\b", category):
        return "dairy food"
    foods = [label for label, pattern in _IFSAC_FOODS if pattern.search(category)]
    if source_type == "animal":
        return "animal feed" if foods == ["animal feed"] else ""
    if not foods or "multi-ingredient" in category or len(foods) > 1:
        return "food/food product" if source_type == "food" or "multi-ingredient" in category else ""
    # Without Source Type, "chicken" can be the living bird.
    return "" if foods[0] in _LIVING and source_type != "food" else foods[0]


_NO_SETTING = re.compile(
    r"^(?:(?:the )?(?:terrestrial|anthropogenic(?: terrestrial)?|temperate|tropical|natural|outdoor|bacteria\w*|organic|mixed|biome|environmental?(?: system| material)?|"
    r"laboratory|culture|host|host[- ]associated|animal[- ]associated|human[- ]associated)(?: habitat| biome| environment| metagenome)?|metagenome|sample|isolate|strain)$"
)
_MATERIAL = re.compile(rf"\b{_BODY}\b|\b(?:sputum|pus|abscess|mucus|mucosa|hemolymph|biopsy|bile|gills?|ulcers?|lesions?|secretions?|exudates?|discharge|lavage|aspirates?|(?:internal )?organs?|ear|eye|nose|nares|throat|tonsils?|liver|spleen|kidneys?|heart|brain|bladder|stomach|placenta|f(?:o)?etus|joint|bones?|groin|axilla|perineum|genital|cervix|cervical|uter\w+|semen|prostate|pleural|synovial|peritone\w+|csf|cerebrospinal|digestive tract)\b")
_HOST_WORDS = re.compile(r"\b(?:host|animal|insect|fish|coral|sponge|termite|bee|beetle|mosquito|tick|nematode|mollusc|invertebrate|bird|mammal)[- ]?(?:associated|metagenome|habitat)?\b")
_PLANT_WORDS = re.compile(r"\b(?:plants?|rhizosphere|phyllosphere|root nodules?|roots?|leaf|leaves|endosphere|seeds?|stems?)\b")
_PACKAGE_CATEGORY = {
    "human-gut": "Human", "human-oral": "Human", "human-skin": "Human", "human-vaginal": "Human", "human-associated": "Human", "plant-associated": "Plant",
    "host-associated": "Host type not stated", "soil": "Natural environment", "water": "Natural environment", "sediment": "Natural environment", "air": "Natural environment",
    "wastewater": "Wastewater and engineered", "built": "Wastewater and engineered", "symbiont-associated": "Host type not stated",
}


def environment_texts(row: Mapping[str, Any]) -> list[tuple[str, str]]:
    """Informative texts of the fields that describe the setting, the most specific first."""
    texts = []
    for column in ("Environment Medium", "Environment (Local Scale)", "Submitted Metagenome Source", "Submitted Animal Environment", "Environment (Broad Scale)"):
        text = _clean(row.get(column))
        if len(text) > 2 and re.search(r"[a-z]{3}", text) and not _NO_SETTING.match(text):
            texts.append((column, text))
    return texts


def source_substitute(row: Mapping[str, Any]) -> tuple[str, str]:
    """The field that says what was sampled when Isolation Source is empty, and its text without ontology codes.

    Many records name the specimen only as the environment medium ("faeces") or local scale ("blood").
    """
    if not re.sub(r"[\W_]", "", str(row.get("Isolation Source") or "")) or str(row.get("Isolation Source")).lower() in {"absent", "unknown", "missing"}:
        sample = _clean(row.get("Sample Type"))
        if not is_laboratory_form(sample) and (_MATERIAL.search(sample) or re.search(r"\bclinical (?:sample|specimen|isolate|swab)s?\b|\b(?:screening|surveillance) swabs?\b", sample)):
            return "Sample Type", sample
        site = _clean(row.get("Isolation Site"))
        if _MATERIAL.search(site) and not _NOT_THE_HOST.search(site) and len(site) < 60:
            return "Isolation Site", site
        for column, text in environment_texts(row):
            if column in ("Environment Medium", "Environment (Local Scale)") and _MATERIAL.search(text) and not _NOT_THE_HOST.search(text):
                return column, text
    return "", ""


_LABORATORY_FORM = {
    "pure", "mixed", "single", "whole", "axenic", "bacterial", "bacteria", "bacterium", "microbial", "microbe", "cell", "cells", "clonal", "culture", "cultures", "cultured",
    "isolate", "isolates", "isolated", "strain", "colony", "organism", "dna", "genomic", "genome", "monoisolate", "monoculture", "of", "a", "from",
    "type", "wgs", "culure", "culuture", "mono", "one", "species", "isolation", "amplified", "liquid", "broth", "plate", "pellet", "sample",
}


def is_laboratory_form(value: Any) -> bool:
    """"Pure culture" or "single cell" says what was sequenced, not what was sampled."""
    words = re.findall(r"[a-z]+", str(value or "").lower())
    return bool(words) and set(words) <= _LABORATORY_FORM and words != ["sample"]


def use_informative_text(row: dict[str, Any]) -> dict[str, Any]:
    """Put the text that names the specimen where the rules look for it; returns the submitted values to put back."""
    held = {}
    row["Source_Text_Field"], text = source_substitute(row)
    if text:
        held["Isolation Source"] = row.get("Isolation Source")
        row["Isolation Source"] = text
    if is_laboratory_form(row.get("Sample Type")):
        held["Sample Type"] = row["Sample Type"]
        row["Sample Type"] = None
    return held


def package_category(package: Any) -> str:
    text = str(package or "")
    if text.startswith("Pathogen.cl"):
        return "Host type not stated"
    match = re.match(r"M(?:IGS|IMS|IMAG|ISAG|IUVIG)\.\w+\.([a-z-]+)", text)
    return _PACKAGE_CATEGORY.get(match[1], "") if match else ""
