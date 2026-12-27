"""The most exact host a submitter named, and one label for each NCBI taxonomy number.

The host dictionary knows common hosts. For names it does not know it fell back on
a broad group ("Teratoscincus przewalskii" became Reptilia) or on one word of the
name ("Black Tiger Shrimp" became Panthera tigris). Two files built from NCBI
Taxonomy repair that: every scientific name and reviewed common name seen in the
submitted text, and the scientific name for labels that were common names.
"""

from __future__ import annotations

import csv
import functools
import re
from pathlib import Path
from typing import Any, Mapping, NamedTuple

_FOLDER = Path(__file__).resolve().parent / "standardization"
CONTEXT_COLUMNS = ("Isolation Source", "Isolation Site", "Sample Type", "Environment Medium", "Submitted Metagenome Source")
# These methods read one word of the text, so a full name in the same text is better evidence.
_GUESSES = {"cleaned_match", "broad_dictionary", "context_cleaned_match", "context_broad_dictionary", "context_dictionary", "unmapped"}
# "Rock nearby Barbacenia macrantha specimens" is not a sample of the plant.
_AROUND = re.compile(
    r"\b(?:nearby|near|adjacent|next to|beside|bulk|under|beneath|below|around|surround\w*|vicinity|field|orchard|plantation|forests?|humus|cultivated with|planted|estuary|river|lake|bay|"
    r"pond|tank|tanks|aquarium|facility|carcass\w*|carrion|seawater|sea water|water|sediments?|(?:top)?soils?|mud|swabs?|process\w*|compost\w*|decompos\w*|termitarium|nest|bloom|culture medium|inoculat\w*|antagonis\w*|trap|bark beetle)\b", re.I)
_ON_PLANT = re.compile(r"\brhizo\w*|\broots?\b|\bnodul\w*|\bendophy\w*|\bphyllo\w*|\blea(?:f|ves)\b|\bstems?\b", re.I)
_PERSON = re.compile(r"\b(?:humans?|patients?|wom[ae]n|child\w*|infants?|clinical|homo sapiens|hospital\w*)\b", re.I)
# Words that are not the host they look like, by the label they were given.
_NOT_THIS_HOST = {
    "Porifera": re.compile(
        r"environ\w*|\bswab|\bdrain|\bfloor|\bcooler|\bwalk ?in|\bkitchen|\bcleaning|\bbags?\b|\bcarriers?\b|\broom\b|\bdoor|\bwall|\bsink|\bmachine|\bliquid|\bretail|\bprocessing|\bpackag\w*|\bdish|"
        r"\bsponge #|\blocation not|\bshelv|\btable|\bequipment|\bsurface sponge", re.I),
    "Metazoa": re.compile(r"\bfeeds?\b|\bpet food|\bhuman, animal\b|\bburrow", re.I),
    "Mammalia": re.compile(r"\bfeeds?\b|\btrailer", re.I),
    "Aves": re.compile(r"\bfeeds?\b", re.I),
    "Viridiplantae": re.compile(
        r"\b(?:treatment|cook|processing|power|bio-?gas|waste\w*|management|chemical|industrial|slaughter\w*|packing|manufactur\w*|production|desalination|dairy|food|poultry|meat|sewage|water|pilot|recycling|"
        r"rendering|cement|nuclear|steel|sludge|composting|digest\w*|fermentation|bottling|powder|wood ?-?working|oxygen[- ]producing|ethanol|paper|pulp|textile|filtration)(?: \w+){0,2} plants?\b|\bplant (?:floor|drain|environment|surface|equipment)|\bmangrove\b.*\b(?:sediments?|mud|soils?|water|swamp|lagoon)|\b(?:mud|clay|sediments?|soils?)\b.*\bmangrove|"
        r"\bin-?plant\b|\btree-?holes?\b", re.I),
    # "Hot dog" is a sausage, "sea cucumber" an animal and "cocoa bean" no bean.
    "Canis lupus familiaris": re.compile(r"\b(?:hot|corn)[ -]?dogs?\b", re.I),
    "Cucumis sativus": re.compile(r"\bsea cucumbers?\b", re.I),
    "Phaseolus": re.compile(r"\b(?:cocoa|cacao|coffee|soy|soya|castor|vanilla) ?beans?\b", re.I),
    "Poaceae": re.compile(r"\bgrass ?(?:grubs?|hoppers?)\b", re.I),
    "Lepidoptera": re.compile(r"\bmoth beans?\b", re.I),
    "Malus domestica": re.compile(r"\bapple snail|\bpineapple|\bcustard apple", re.I),
    "Phocidae": re.compile(r"\bseal (?:of|on|from) (?:a|the)\b|\bdoor seal|\bseals?\b.*\b(?:pump|gasket|door)", re.I),
    "Camellia sinensis": re.compile(r"\bherbal\b", re.I),
    "Rhinocerotidae": re.compile(r"\bbeetles?\b", re.I),
    "Clupeidae": re.compile(r"\bnon-host\b", re.I),
}


_PARASITES = {"Ixodida", "Siphonaptera", "Phthiraptera", "Acari", "Culicidae", "Diptera", "Eukaryota"}


class Name(NamedTuple):
    name: str
    taxid: str
    broader: frozenset[str]


@functools.lru_cache(maxsize=1)
def _names() -> dict[str, Name]:
    with (_FOLDER / "host_names_from_taxonomy.csv").open(encoding="utf-8", newline="") as handle:
        return {row["phrase"]: Name(row["name"], row["taxid"], frozenset(row["broader_names"].split("|"))) for row in csv.DictReader(handle)}


@functools.lru_cache(maxsize=1)
def _labels() -> dict[tuple[str, str], tuple[str, str]]:
    with (_FOLDER / "host_label_names.csv").open(encoding="utf-8", newline="") as handle:
        return {(row["label"].lower(), row["label_taxid"]): (row["name"], row["taxid"]) for row in csv.DictReader(handle)}


@functools.lru_cache(maxsize=1)
def _word_corrections() -> dict[str, tuple[tuple[re.Pattern[str], str, str], ...]]:
    """"Prairie dog" is no dog and "sea lion" no lion. For each label, the words that mean another creature or none at all."""
    found: dict[str, list[tuple[re.Pattern[str], str, str]]] = {}
    with (_FOLDER / "host_word_corrections.csv").open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            found.setdefault(row["label"].lower(), []).append((re.compile(row["pattern"], re.I), row["name"], row["taxid"]))
    return {label: tuple(rules) for label, rules in found.items()}


def host_name_taxids() -> list[str]:
    """Taxonomy numbers whose lineage is read once, together with the dictionary's own."""
    corrected = {taxid for rules in _word_corrections().values() for _, _, taxid in rules if taxid}
    return sorted({name.taxid for name in _names().values()} | {taxid for _, taxid in _labels().values()} | corrected)


@functools.lru_cache(maxsize=50_000)
def names_in(text: str) -> tuple[Name, ...]:
    """Every host named in the text, longest names first, without a group that contains another one."""
    names, words, used, found = _names(), re.sub(r"[^a-z0-9.\- ]+", " | ", text.lower().replace("_", " ")).split(), set(), []
    if whole := names.get(" ".join(words).strip(". ")):
        return (whole,)
    for length in (4, 3, 2):
        for start in range(len(words) - length + 1):
            if any(place in used for place in range(start, start + length)):
                continue
            phrase = " ".join(words[start:start + length]).strip(".")
            if name := names.get(phrase) or (names.get(phrase[:-1]) if phrase.endswith("s") else None):
                used.update(range(start, start + length))
                if name not in found:
                    found.append(name)
    return tuple(name for name in found if not any(name.name.lower() in other.broader for other in found))


def not_this_host(label: str, text: Any) -> bool:
    pattern = _NOT_THIS_HOST.get(label)
    return bool(pattern and pattern.search(str(text or "")))


_FED = re.compile(r"\bfeeds?\b(?! ?lots?)|\bfeedstuffs?\b", re.I)
_PET_FOOD = re.compile(r"\b(?:dog|cat|pet)s? (?:treats?|chews?|foods?|biscuits?)\b|\b(?:treats?|chews?) (?:for )?(?:dog|cat|pet)s?\b", re.I)
_SCIENTIFIC = re.compile(r"[A-Z][a-z]{3,} (?:sp\.?|spp\.?|[a-z]{4,})(?: .*)?")


def _wrong_context(row: Mapping[str, Any], label: str, source: Any) -> bool:
    """A dog treat is not a dog, and the "female abdomens" of a whitefly are not a woman."""
    text, submitted = str(source or ""), str(row.get("Host") or "").strip()
    if not submitted and ((_FED.search(text) and not re.search(r"(?i)\b(?:guts?|intestin\w*|f(?:a)?eces|f(?:a)?ecal|stool|ca?ecal|rumen|milk|fed)\b", text)) or (label.startswith(("Canis", "Felis")) and _PET_FOOD.search(text))):
        return True
    return label == "Homo sapiens" and bool(_SCIENTIFIC.fullmatch(submitted)) and not _PERSON.search(submitted) and not re.match(r"(?i)homo\b", submitted) and not _PERSON.search(text)


def exact_host(row: Mapping[str, Any], host: Mapping[str, Any], source: Any) -> tuple[dict[str, Any], Any]:
    """The host with the most exact name the submitter gave, and the text that names it."""
    host, method, label = dict(host), str(host.get("Host_SD_Method") or ""), str(host.get("Host_SD") or "")
    if host.get("Host_TaxID") and method.startswith("context_") and (not_this_host(label, source) or _wrong_context(row, label, source)):
        host = {"Host_SD": "", "Host_TaxID": "", "Host_SD_Method": "missing", "Host_SD_Confidence": "none"}
        method, label = "missing", ""
    if method in {"non_host_source", "not_identifiable"}:
        return host, source
    submitted = str(row.get("Host") or "").strip()
    known = bool(host.get("Host_TaxID"))
    texts = [(submitted, "taxonomy_name")] if submitted else []
    if not submitted or method.startswith("context_") or not known:
        texts += [(str(row.get(column) or "").strip(), "context_taxonomy_name") for column in CONTEXT_COLUMNS]
    for text, found_in in texts:
        found = names_in(text) if text else ()
        if not found:
            continue
        name = found[0]
        # "Eucalyptus urophylla x E. maidenii" is a cross, so only a name that is itself a cross fits it.
        if len(found) > 1 or (" x " in text.lower() and " x " not in name.name) or (known and (name.name == label or label.lower().startswith(name.name.lower()))):
            return host, source
        if known and method.startswith("context_") and found_in == "taxonomy_name":
            pass  # The host field names it; the other fields only gave a hint.
        elif known and not (label.lower() in name.broader and " " not in label):
            # A species label stays the label for its subspecies, and "Niviventer confucianus tick" is a tick.
            if label.lower() in name.broader or label in _PARASITES:
                return host, source
            if method not in _GUESSES or text != str(source or "").strip() or _PERSON.search(text):
                return host, source
        if not known and found_in != "taxonomy_name" and _AROUND.search(text) and not _ON_PLANT.search(text):
            return host, source
        return {
            "Host_SD": name.name, "Host_TaxID": name.taxid, "Host_SD_Method": found_in,
            "Host_SD_Confidence": "high" if found_in == "taxonomy_name" else "medium", "Host_Review_Status": "accepted",
        }, text
    return host, source


# Food for infants and the rooms of a patient are not the infant and not the patient.
_INFANT_FOOD = re.compile(r"\b(?:infants?|bab(?:y|ies))\b.*\b(?:cereals?|oatmeal|foods?|formulas?)\b|\b(?:cereals?|oatmeal|multi-?grain|milk-based)\b.*\b(?:infants?|bab(?:y|ies))\b", re.I)
PATIENT_PLACE = re.compile(
    r"\bpatients?(?:'s|s')? (?:bed(?: ?(?:side|rails?|zone|dings?|room))?|areas?|spaces?|environments?|toilets?|bath ?rooms?|rooms?|cages?|lockers?|zones?|unit|files?|tables?|sinks?)\b|\b(?:sinks?|surfaces?|toilets?|floors?) (?:in|of|from|near) (?:the |a )?patients?\b", re.I)
_FROM_THE_BODY = re.compile(
    r"\b(?:f(?:a)?eces|f(?:a)?ecal|stools?|sputum|blood|urine|pus|wounds?|skin|rectal|nasal|oral|throat|saliva|swabs? of (?:the )?patients?|isolated from (?:a |the )?patients?|aspirat\w*|tissues?|vagin\w*|gut|infect\w*|diarrh\w*|colonized)\b", re.I)


# The submitter chose the form for human samples, and then described farm soil, a kitchen or a food.
_FORM_FOR_PEOPLE_USED_FOR_A_PLACE = re.compile(r"^(?:environment|food|food source) \||\| (?:environment|staff living area) - |\bhospital wastewater\b", re.I)


def corrected_host(row: Mapping[str, Any], host: Mapping[str, Any], source: Any) -> dict[str, Any]:
    """The creature the whole phrase names, where one word of it had been taken for another creature."""
    host, text = dict(host), str(source or row.get("Host") or "").replace("_", " ").strip()
    label, method = str(host.get("Host_SD") or ""), str(host.get("Host_SD_Method") or "")
    nobody = {**host, "Host_SD": "", "Host_TaxID": "", "Host_SD_Method": "missing", "Host_SD_Confidence": "none", "Host_Review_Status": "missing"}
    if label == "Homo sapiens" and method == "submitted_package" and _FORM_FOR_PEOPLE_USED_FOR_A_PLACE.search(f"{row.get('Environment (Broad Scale)') or ''} | {row.get('Environment (Local Scale)') or ''} | {row.get('Environment Medium') or ''}"):
        return nobody
    if not text:
        return host
    if label == "Homo sapiens" and method.startswith("context_") and not _FROM_THE_BODY.search(text) and (_INFANT_FOOD.search(text) or PATIENT_PLACE.search(text)):
        return nobody
    known = bool(host.get("Host_TaxID"))
    if not known and not str(row.get("Host") or "").strip():
        return host
    for pattern, name, taxid in _word_corrections().get(label.lower() if known else "", ()):
        if pattern.search(text if known else str(row.get("Host")).replace("_", " ").strip()):
            if not taxid:
                return nobody
            if (name, taxid) == (label, str(host.get("Host_TaxID"))):
                return host
            confidence = "medium" if method.startswith("context_") else "high"
            return {**host, "Host_SD": name, "Host_TaxID": taxid, "Host_SD_Method": "context_word_in_context" if method.startswith("context_") else "word_in_context", "Host_SD_Confidence": confidence, "Host_Review_Status": "accepted"}
    if label == "Nelumbo nucifera" and text.lower() == "lotus" and re.match(r"(?:Meso|Brady)?rhizobium\b", str(row.get("Organism Name") or ""), re.I):
        # Root nodule bacteria live on the bird's-foot trefoils (Lotus), not on the water plant.
        return {**host, "Host_SD": "Lotus", "Host_TaxID": "3867", "Host_SD_Method": "word_in_context"}
    return host


def scientific_label(host: Mapping[str, Any]) -> dict[str, Any]:
    """"Giant panda" and "Ailuropoda melanoleuca" are one host, so they get one label."""
    host = dict(host)
    if name := _labels().get((str(host.get("Host_SD") or "").lower(), str(host.get("Host_TaxID") or ""))):
        host["Host_SD"], host["Host_TaxID"] = name
    if not host.get("Host_TaxID"):
        # "Hospital surface" or "Tool" stays readable in Host; a label always has a taxonomy number.
        host["Host_SD"] = ""
    return host
