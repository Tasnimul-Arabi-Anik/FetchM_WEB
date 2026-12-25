"""Serotype (serovar) of a genome, as NCBI or the submitter reports it. FetchM does not predict it from the sequence.

A serovar is a type within a species, not a rank of its own, so all serovars of Salmonella enterica
count as one species and the serovar has its own column. The organism name in NCBI comes first; the
submitted serovar or serotype is used when the name holds none and the text is a single clear type.
Lists ("Derby|Agona"), sequence types and notes ("pending") stay blank here and are kept as submitted.
"""

from __future__ import annotations

import csv
import re
from functools import lru_cache
from pathlib import Path

from submitted_record import is_missing

_IN_NAME = re.compile(r"\bsero(?:var|type|group)\s+(.+?)(?=\s+(?:str\.|strain|substr\.)|$)", re.I)
_COLI_IN_NAME = re.compile(r"\b(O\d+(?:[a-z]{1,2})?:(?:H\d+|H-|NM|K\d+(?::H\d+|:NM)?))(?![\w:])")
_LEAD = re.compile(r"^(?:sero(?:var|type|group)|serogroup/serotype|capsular (?:sero)?type|type)[\s_:]+", re.I)
_SALMONELLA_LEAD = re.compile(r"^(?:salmonella|s\.)\s+(?:enterica\s+)?(?:(?:subsp|ssp)\.?\s+\w+\s+)?(?:(?:sero(?:var|type)|sv|ser)\.?\s+)?", re.I)
# "I 4,[5],12:i:-": the Roman number is the subspecies.
_SUBSPECIES = re.compile(r"^(?:SI|I{1,3}[ab]?|IV|VI?)[\s_]+(?=[\d\[(\-])|^(?:I)(?=\d)")
_FORMULA = re.compile(r"(?:[\d\[\](),+\-]+):[a-z0-9\[\](),.\-]+(?::[a-z0-9\[\](),.\-]+)*")
_MONOPHASIC = re.compile(r"\bmonophasic\b", re.I)
_COLI = re.compile(r"O(\d{1,3}(?:[a-z]{1,2})?)(?::\[?(H\d{1,2}|H-|HNT|NM|NT)\]?)?")
_SHIGELLA = re.compile(r"(?:[1-5][abc]?|6|X|Y|Xv|Yv|1c)")
_LISTERIA = re.compile(r"(?:1/2[abc]|3[abc]|4[abcdeh]|4ab|7)(?:[,\-/ ]+(?:1/2[abc]|3[abc]|4[abcde]|7))*")
_PNEUMO = re.compile(r"\d{1,2}[A-H]?\d?")
_VIBRIO = re.compile(r"O\d{1,3}(?::K(?:\d{1,2}|UT))?")
_KLEBSIELLA = re.compile(r"KL?\d{1,3}")


@lru_cache(maxsize=1)
def salmonella_serovars() -> dict[str, str]:
    path = Path(__file__).with_name("standardization") / "salmonella_serovars.csv"
    if not path.exists():
        return {}
    with path.open(encoding="utf-8", newline="") as handle:
        return {_key(row["serovar"]): row["serovar"] for row in csv.DictReader(handle)}


def _key(text: str) -> str:
    return re.sub(r"[^a-z0-9+]", "", text.lower())


def _salmonella(text: str) -> str:
    text = _SALMONELLA_LEAD.sub("", text).strip(" \"'")
    if _MONOPHASIC.search(text) and "typhimurium" in text.lower():
        return "4,[5],12:i:-"
    text = _LEAD.sub("", _SUBSPECIES.sub("", text)).strip()
    text = re.sub(r"\s*\([A-Z][a-z]+\)$", "", text) if _FORMULA.match(text) else text
    formula = re.sub(r"\s+", "", text)
    if _FORMULA.fullmatch(formula):
        # The factors 1 and 5 come and go with the strain and the way of writing, so these are one serovar.
        if match := re.fullmatch(r"(?:\[?1\]?,)?4,(?:\[?5\]?,)?(?:\[?12\]?):([a-z]):-", formula):
            return f"4,[5],12:{match[1]}:-"
        return formula
    if _key(text) in {"java", "paratyphibvarjava"} or re.match(r"paratyphi ?b var\.? ?(?:l ?\(?\+|d-? ?tartrate ?\+|java)", text, re.I):
        return "Paratyphi B var. Java"
    return salmonella_serovars().get(_key(text), "")


def _escherichia(text: str) -> str:
    text = re.sub(r"^(?:E(?:scherichia|\.)?\s*coli\s+)", "", text, flags=re.I)
    if match := _COLI.fullmatch(re.sub(r"\s+", "", text).replace("[H", "[H").upper().replace("AB", "ab").replace("AC", "ac")):
        flagella = (match[2] or "").replace("HNT", "").replace("NT", "").replace("NM", "H-")
        return f"O{match[1].lower()}" + (f":{flagella}" if flagella else "")
    return ""


def _shigella(text: str) -> str:
    text = re.sub(r"^(?:Shigella|S\.)\s+(?:flexneri|boydii|dysenteriae|sonnei)\s*", "", text, flags=re.I).strip()
    if match := re.fullmatch(r"([1-5])([ABC])", text):
        text = match[1] + match[2].lower()
    return text if _SHIGELLA.fullmatch(text) else ""


def _simple(pattern: re.Pattern[str], text: str) -> str:
    return text if pattern.fullmatch(text) else ""


def from_submitted(genus: str, species: str, submitted: str) -> str:
    text = re.sub(r"\s+", " ", submitted).strip()
    if is_missing(text) or len(text) > 60 or re.search(r"[|]| or |pending|undetermined|unnamed|untyp|\bST ?\d", text, re.I):
        return ""
    if genus == "Salmonella":
        return _salmonella(text)
    text = _LEAD.sub("", text)
    if genus == "Escherichia":
        return _escherichia(text)
    if genus == "Shigella":
        return _shigella(text)
    if genus == "Listeria":
        return re.sub(r"[,\-/ ]+(?=(?:1/2|[347]))", "/", _simple(_LISTERIA, text)).replace("1//2", "1/2") if _LISTERIA.fullmatch(text) else ""
    if species == "Streptococcus pneumoniae":
        return _simple(_PNEUMO, text.upper())
    if species == "Streptococcus agalactiae":
        return _simple(re.compile(r"I[abc]|II|III|IV|V|VI|VII|VIII|IX"), text)
    if genus == "Vibrio":
        return _simple(_VIBRIO, text.replace(" ", ""))
    if genus == "Klebsiella":
        return _simple(_KLEBSIELLA, text)
    if species == "Neisseria meningitidis":
        return _simple(re.compile(r"[ABCWXYEZ]|W135"), text).replace("W135", "W")
    if species == "Legionella pneumophila":
        return _simple(re.compile(r"\d{1,2}"), re.sub(r"^(?:sg|lp)[ -]?", "", text, flags=re.I))
    if species == "Haemophilus influenzae":
        return _simple(re.compile(r"[a-f]"), text.lower())
    if species == "Yersinia enterocolitica":
        return re.sub(r"^O:?", "O:", text) if re.fullmatch(r"O:?\d{1,2}(?:,\d{1,2})*[ab]?", text) else ""
    return ""


def serotype_of(organism_name: str, species: str = "", submitted: str = "") -> tuple[str, str]:
    """The serotype and where it was read: "organism name", "submitted serotype" or nothing."""
    name = re.sub(r"\s+", " ", str(organism_name or "")).strip()
    genus = name.split(" ", 1)[0]
    if match := _IN_NAME.search(name):
        value = match[1].strip()
        if genus == "Salmonella":
            value = _salmonella(value) or value
        elif genus in {"Escherichia", "Shigella", "Listeria"}:
            value = from_submitted(genus, species, value) or value
        return value, "organism name"
    if genus == "Escherichia" and (match := _COLI_IN_NAME.search(name)):
        return _escherichia(match[1]) or match[1], "organism name"
    value = from_submitted(genus, species or " ".join(name.split()[:2]), str(submitted or ""))
    return (value, "submitted serotype") if value else ("", "")
