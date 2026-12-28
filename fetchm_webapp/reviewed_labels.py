"""What the reading of every rarely used description taught.

All 124,000 different descriptions used by at most 1,000 genomes were read against their labels (docs/RARE_WORDING_REVIEW.md).
Mistakes that follow a pattern are rules here. A description whose words fit no rule ("apon chips", "SQUEEGEE") is kept
with its reviewed labels in standardization/reviewed_descriptions.csv, digits written as "#". The file is keyed by the
submitted words, so it never depends on an accession and gives the same labels each time.

This is the last step, after the isolation source, the sample and the group agree with each other.
"""

from __future__ import annotations

import csv
import functools
import re
from pathlib import Path
from typing import Any, Callable, Mapping

from everyday_words import FERMENTED, HEALTHCARE, SEAFOOD, _ILL, _named_by_host, _rx
from host_disease import diseases_in
from sample_material import words
from source_category import (
    AGRICULTURAL, ANIMAL, ANIMAL_CLINICAL, ANIMAL_OR_FOOD, CATEGORY_BY_LABEL, COMBINED, FOOD_PROCESSING, FRESH, GEOLOGIC, GROUND, MARINE, OTHER_HOST, PLANT, PLANT_OR_FOOD, SOIL, _text, host_kind, human_status,
)
from submitted_record import is_missing

METHOD = "reviewed_description"
IN_WORDS = "word_in_context"
_FILE = Path(__file__).resolve().parent / "standardization" / "reviewed_descriptions.csv"
KEY_COLUMNS = (
    ("source", "Isolation Source"), ("host", "Host"), ("host text", "Submitted Host Description"), ("sample", "Sample Type"), ("site", "Isolation Site"),
    ("broad", "Environment (Broad Scale)"), ("local", "Environment (Local Scale)"), ("medium", "Environment Medium"), ("disease", "Host Disease"),
    ("metagenome", "Submitted Metagenome Source"), ("type", "Submitted Source Type"), ("food", "Submitted Food Product"), ("ifsac", "Submitted IFSAC Category"),
)


def description(row: Mapping[str, Any]) -> str:
    """The submitted words of one record in one line; the same words with other numbers are one description."""
    parts = []
    for name, column in KEY_COLUMNS:
        value = row.get(column)
        text = "" if is_missing(value) else re.sub(r"\s+", " ", str(value)).strip()[:240]
        if text:
            parts.append(f"{name}: " + re.sub(r"\d+", "#", text.lower()))
    return " | ".join(parts)


@functools.lru_cache(maxsize=1)
def _table() -> dict[str, dict[str, str]]:
    if not _FILE.exists():
        return {}
    with _FILE.open(encoding="utf-8", newline="") as handle:
        return {line["description"]: line for line in csv.DictReader(handle)}


def reviewed(row: Mapping[str, Any]) -> Mapping[str, str]:
    return _table().get(description(row), {})


def no_host_in_words(row: Mapping[str, Any]) -> Callable[[str], bool]:
    """"Cape Cod" is no cod, and a "pig farm" is a place, not a pig. Asked before other steps change the text."""
    listed = reviewed(row).get("host") == "none"
    source = words(_text(row, "Isolation Source"))
    place = is_missing(row.get("Host")) and is_missing(row.get("Isolation Site")) and bool(_FARM.search(source) or _SLAUGHTER.search(source))
    return lambda method: listed or (place and method.startswith("context_"))


# --- the animal a food comes from ------------------------------------------------------------------------------------
_ANIMAL_OF_MEAT = {
    "beef": ("Bos taurus", "9913"), "pork": ("Sus scrofa", "9823"), "chicken meat": ("Gallus gallus", "9031"), "chicken carcass": ("Gallus gallus", "9031"),
    "turkey meat": ("Meleagris gallopavo", "9103"), "turkey carcass": ("Meleagris gallopavo", "9103"),
}
_ANIMAL_WORDS = {
    "Bos taurus": r"\bbeef\b|\bveal\b|\bcows?\b|\bcattle\b|\bbovine\b", "Sus scrofa": r"\bpork\b|\bpigs?\b|\bswine\b|\bhogs?\b|\bbacon\b|\bham\b", "Gallus gallus": r"\bchickens?\b|\bbroilers?\b", "Meleagris gallopavo": r"\bturkeys?\b",
    "": r"\bducks?\b|\bgoose\b|\bgeese\b|\blambs?\b|\bmutton\b|\bsheep\b|\bgoats?\b|\bbuffalo\b|\bbison\b|\byak\b|\bcamels?\b|\bfish\b|\bvenison\b|\bdeer\b|\bpoultry\b",
}


def animal_of_meat(row: Mapping[str, Any]) -> tuple[str, str]:
    """"Comminuted beef" comes from cattle as surely as "comminuted chicken" from a chicken. Mixed meat names nobody."""
    name, number = _ANIMAL_OF_MEAT.get(str(row.get("Sample_Type_SD") or ""), ("", ""))
    if row.get("Sample_Type_SD") == "carcass swab/rinse":
        # The rinse of a whole chicken comes from a chicken.
        named = [pair for pair in dict.fromkeys(_ANIMAL_OF_MEAT.values()) if re.search(_ANIMAL_WORDS[pair[0]], words(_text(row, "Isolation Source", "Host", "Submitted Food Product")))]
        name, number = named[0] if len(named) == 1 else ("", "")
    if not name or row.get("Source_Category_SD") != "Food" or str(row.get("Host_TaxID") or "") or reviewed(row).get("host") == "none":
        return "", ""
    text = words(_text(row, "Isolation Source", "Host", "Submitted Food Product"))
    said = {animal for animal, pattern in _ANIMAL_WORDS.items() if re.search(pattern, text)}
    return (name, number) if said == {name} else ("", "")


# --- the sample -----------------------------------------------------------------------------------------------------
_PERSON_OR_ANIMAL = {"Human", "Animal", "Host type not stated"}
# A discharge or an exudate comes from the place it is named after, not from a wound.
_DISCHARGE = (
    (_rx(r"\botorr\w*|\bears?\b|\bauricular\b"), "ear specimen"), (_rx(r"\beyes?\b|\bocular\b|\bconjunctiv\w*"), "eye specimen"), (_rx(r"\bvagin\w*|\bleu[ck]orr\w*"), "vaginal specimen"),
    (_rx(r"\bcervi(?:x|cal)\b"), "cervical specimen"), (_rx(r"\bnasal\b|\bnose\b|\brhinorr\w*|\bsinus\b"), "nasal specimen"), (_rx(r"\bphar[yi]n\w*|\bthroat\b|\bsputum\b"), "throat/oropharyngeal specimen"),
    (_rx(r"\burethr\w*"), "urethral specimen"), (_rx(r"\bpeni(?:s|le)\b|\bprepu\w*|\buter(?:us|ine)\b|\bgenital\w*"), "genital/reproductive tract specimen"), (_rx(r"\brect(?:al|um)\b|\banal\b|\banus\b"), "rectal/perianal specimen"),
    (_rx(r"\bbile\b|\bbiliary\b|\bnasobiliary\b|\bhepatic drain\w*"), "bile"), (_rx(r"\bchest drain|\bpleura\w*|\bthora\w*"), "pleural fluid"), (_rx(r"\bperiton\w*|\babdominal drain\w*|\bdrain\w* fluid \(?abdom\w*|\bascit\w*"), "peritoneal/ascitic fluid"),
    (_rx(r"\bknee ?-?joint\b|\bsynovi\w*|\barticular\b"), "synovial/joint fluid"),
)
_WOUND = _rx(r"\bwounds?\b|\bincision\w*|\bsurgical\b|\bulcers?\b|\bburns?\b|\bquirurgical\b")
_DRAINED = _rx(r"^(?:\w+ ){0,3}(?:drain(?:age|ed)?(?: tube)?(?: (?:fluids?|liquid|discharge|secretion|fluid culture))?|fluid from drain|fluid[ ,]+(?:ir )?drain|aspirate,? (?:jp )?drain)$")
_ABSCESS = _rx(r"\babs[cs]?es+s?e?s?\b|\babces+e?s?\b|\bpus\b|\bpurulent\b|\bfurunc\w*|\bcarbunc\w*")
_SWAB_OF = (
    (_rx(r"\bph?ar[yi]n[a-z]*|\boo?r?o?h?pharyn\w*|\borohpar\w*|\bphanrynx\b|\bpharnx\b|\brhinopharynx\b|\bthroat\b|\btonsil\w*"), "throat/oropharyngeal swab"),
    (_rx(r"\br?et?c?t?r?ectas?l\b|\bretc?al\b|\brecatal\b|\breactal\b|\brecal\b|\brecta\b|\bannal\b|\banoractal\b|\bfemalerectal\b|\bmalerectal\b"), "rectal/perianal swab"),
    (_rx(r"\bfeacal\b|\bfa?ecal\b"), "fecal swab"), (_rx(r"\bconj[a-z]*tival\b|\bcunjuctival\b|\bconjunctive\b"), "eye swab"), (_rx(r"\bconjuctival\b"), "eye swab"),
    (_rx(r"\baxil+ar?\b|\bgroin\b|\bumbilic\w*|\bnavel\b|\bskin\b|\bcutane?o?us\b"), "skin swab"),
)
# Misspelled, shortened or foreign names of a specimen, read only where no sample was found.
_CLINICAL_NAMES = tuple((re.compile(pattern), label) for pattern, label in (
    (r"\babs[cs]?es+\w*|\babsc\b|\babscs\b|\babs[- ]?(?:abd|kid|right)\b|\babces\w*|\babsze\w*|\bpurul\w*|\bpus\b|\bfur+[ou]n[ck]\w*|\bfuroncle\b|\bcarbunc\w*|\bburbuncle\b|\bpyogenic fluids?\b|\bphlegmon\w*", "pus/abscess material"),
    (r"^bld\w*\b|\bblodd?stream inf\w*|\bblood ?stream inf\w*|\bblodkultur\b|\bvenipuncture\b|\bbood\b|\bvenousblood\b|\bsangre\b|\bblodcult\w*|\bmaternalblood\b|\bmediportblood\b|\bperipheralblood\b|\bbloed\b", "blood"),
    (r"\bcatheteruria\b|\burin(?:e|a|ai?ry catheter)?\b|\buricult\b|\buirne\b|\borine\b|\bmsu\b|\bmidstream\b", "urine"),
    (r"^sput\b|\bsuputum\b|\bsptum\b|\bsputa\b|\bsputamentum\b|\bflegm\b|\bcrachat\b|^(?:human )?spit$|\besputum\b|\bexpectorat\w*", "sputum"),
    (r"\bfeacal\b|\bfecaes\b|\bfeeces\b|^fece$|\bstolice\b|^stoll$|\bstuhl\b|\bfaece\b|\bstoole\b|\bwatery stools\b", "feces/stool"),
    (r"\bbron?cho-? ?alveolar (?:lavage|washing|aspirate)\b|\bbroncoalveolar\b|\bbrochoalveolar\b|\balveolar washing\b|\bbron?chlavage\b", "bronchoalveolar lavage fluid"),
    (r"\btrach asp\b|\basp trach\b|\bet (?:secr\w*|tip|tube)\b|\bett\b|\btraqu?eal\b|\btrachyl?\b|^trach$|\btacheal\b|\bthracheal\b|\btransth?tracheal\b|\btrachael\b|\btrach\w* wash\b|\btranstracheal\b|\bbroch?eal washing\b|\bnasobronchial lavage\b", "tracheal/bronchial aspirate"),
    (r"^(?!.*\binfect\w*).*(?:\bcatheters?\b|\bcathether\b|\bcathet(?!eruria)\w*\b|\bcateter\b|\bcath\b|\bkathete\w*|\bkatheter\b|\bcvp(?: tip)?\b|\bpicc(?: (?:line|tip))?\b|\bcvc\b|\bhickman\b|\bstents?\b|\bprosthes[ie]s\b|\bprothes\w*|\bimplants?\b|\bpacing wires?\b|\bosteosynthesis plate\b|\bscrews?\b|\biud\b|\bintrauterine (?:contraceptive )?device\b|\bnasogastric tube\b|\bfeeding tube\b)", "medical device/catheter"),
    (r"\bwond\b|\bwonduitstrijk\b|\bwunde?\b|\bwundabstrich\b|\bcwound\b|\bwounds?\b|\bwoung\b|\bwoun\b|\bbrandwond\b|\blessions?\b|\bdecubi\w*|\bdekubitus\b|\bpressure sores?\b|\bulcus\b|\bulcers?\b|\bulceration\b|\beschar\b|\blesions?\b|\bdraining tract\b|\bincision(?:al)?\b|\bfistulas?\b|\bsores?\b", "wound/lesion specimen"),
    (r"\btissu\b|\btiss\b|\btisssue\b|\btissies\b|\btissus\b|\bgewebe\b|\bweefsel\b|\bbiopt\w*|\bbipsy\b|\bbiospy\b|\bbiopsie\b|\btejido\b|\bcalf graft\b", "biopsy/tissue"),
    (r"^bilis$|^blie$|\bbil fld\b", "bile"),
    (r"\bhydrothorax\b|\bplevra?e?\b|\bpleural? (?:fuid|cavity|punctate|space|liquid|port|fragments)\b|\bthroacentesis\b|\bpl fl\b", "pleural fluid"),
    (r"\basecites\b|\baszites\w*|\bperit(?: fl|/fld?)\b|\bperitoneal\b|\bintraperitoneal\b|\bcapd\b|\bdialysis (?:liquid|fluid)\b|\bhydroperitoneum\b|\babdominal effusion\b|\bperitoneum\b", "peritoneal/ascitic fluid"),
    (r"\bjoint (?:fld|aspirat\w*|fluid)\b|\bsynovi\w*|\bgelenkpunktat\b|\beffusion of articular cavity\b", "synovial/joint fluid"),
    (r"\bvent\.? liquor\b", "cerebrospinal fluid"),
    (r"\bnasophar\b|\bnasophyrangeal\b|^npa$|^nps$", "nasopharyngeal specimen"),
    (r"^throt$|\borofaryn\w*|\borophyarynx\b|\borapharyn\w*|\boorpharyn\w*", "throat/oropharyngeal specimen"),
    (r"\baqueous humou?r\b|\bconj[a-z]*tival\b|\bconjuctival\b|\bscleral scraping\b|\bintravitreal\b", "eye specimen"),
    (r"\bleu[ck]orr\w*|\bvagiva\b|\bvagain\b", "vaginal specimen"),
    (r"\brektal\w*|\brectalabstrich\b|^rect$|\bparianal\b", "rectal/perianal specimen"),
    (r"\botorr\w*|\bexternal auditory canal\b|\bauditory canal\b|\bmittelohr\b", "ear specimen"),
    (r"\bbucal smear\b", "oral specimen"),
))
# Dead chicks, foals and dogs: the words of a veterinary laboratory.
_ANIMAL_NAMES = tuple((re.compile(pattern), label) for pattern, label in (
    (r"\bpericardi\w*|\bheart\b", "heart tissue"), (r"\bthoracic (?:cavity|fluid)\b|\bpleura\w*", "pleural fluid"), (r"\bjoints?\b|\bhock\b|\bstifle\b|\bsynovi\w*", "synovial/joint fluid"),
    (r"\bguttural pouch\b|\bgutteral pouch\b|\bguttoral pouch\b", "respiratory specimen"), (r"\bsurg\w* screws?\b|\borthop\w* screws?\b|\bimplants?\b|\bcatheters?\b|\bfeeding tube\b", "medical device/catheter"),
))
_PLANT_NAMES = tuple((re.compile(pattern), label) for pattern, label in (
    (r"\broot nodules?\b", "root nodule"), (r"\broots?\b(?! rot)", "plant root"), (r"\blea(?:f|ves)\b(?! ?cutter)", "plant leaf"), (r"\bseeds?\b", "plant seed"), (r"\bstems?\b|\bpseudostem\b", "plant stem"),
))
_GUT_NOT_FECES = _rx(r"\bguts?\b(?!.*\b(?:fa?eces|fa?ecal|stools?|droppings?)\b)")
_SAYS_FECES = _rx(r"\bfa?eces\b|\bfa?ecal\b|\bstools?\b|\bmanure\b")
_WHOLE_CARCASS_RINSE = _rx(r"\bpoultry rinse\b|\bproduct[- ]rinse\b|\brinse[- ](?:chicken|turkey)\b")
_URINE_CATHETER = _rx(r"^(?:indwelling |permanent )?(?:urinary|urine) catheters?(?: tips?)?$")
_ORGAN_OF_ANIMAL = {"heart": "heart tissue", "liver": "liver tissue"}


_RHIZOSPHERE_MISSPELLED = _rx(r"^(?!.*\brhizosph).*\brh?i[sz]h?o[sz]p?h?eri?c?\w*")


def _first(names: tuple[tuple[re.Pattern[str], str], ...], text: str) -> str:
    return next((label for pattern, label in names if pattern.search(text)), "")


_SURROUNDINGS = _rx(r"\b(?:soil|sand|sediment|seawater|water|brine|air)\b")
_SPECIMEN_AS_PLACE = {"stool": "feces/stool", "feces": "feces/stool", "faeces": "feces/stool", "urine": "urine", "blood": "blood", "sputum": "sputum", "saliva": "saliva"}
_FARMED = _rx(r"\bagricultural (?:land|soils?|fields?)\b|\bfarmland\b|\bcropland\b|\barable\b|\bpaddy\b|\brice fields?\b")
_UNDERGROUND = _rx(r"\bsubterranean saltwater\b|\baquifer\b")
_STOOL_OR_RECTAL = _rx(r"^(?:stool|feces) ?(?:/|or) ?(?:rectal|perianal) swabs?$|^rectal swabs? ?(?:/|or) ?(?:stool|feces)$")
_HEAD = _rx(r"\bnose\b|\bnares\b|\bnasal\b|\bthroat\b|\bpharynx\b")
_LOWER = _rx(r"\bperineum\b|\bperianal\b|\bgroin\b|\baxillae?\b|\brect(?:um|al)\b|\bskin\b|\bumbilic\w*")


def _places(row: Mapping[str, Any]) -> str:
    return " ; ".join(words(row.get(column) or "") for column in ("Isolation Source", "Environment (Broad Scale)", "Environment (Local Scale)", "Environment Medium"))


def _sample(row: Mapping[str, Any]) -> str | None:
    """The sample the words name, or None when the present one stands."""
    label, group = str(row.get("Sample_Type_SD") or ""), str(row.get("Source_Category_SD") or "")
    source = words(_text(row, "Isolation Source"))
    if _WHOLE_CARCASS_RINSE.search(source) and "carcass" not in label and group in {"Food", "Animal", "Animal or animal food (not stated)"}:
        return "chicken carcass" if "chicken" in source else "turkey carcass" if "turkey" in source else "poultry carcass"
    if label == "soil" and _FARMED.search(_places(row)):
        return "agricultural soil"
    if label == "seawater" and re.search(r"\bbrackish\b", _places(row)):
        return "estuarine/brackish water"
    if label == "sediment" and _UNDERGROUND.search(_places(row)):
        return "groundwater/aquifer sediment"
    if label and re.search(r"\bsoil or sediment\b", source):
        return "environmental material (type not stated)"
    if _INOCULATED.search(source) and label:
        return ""
    if group in _PERSON_OR_ANIMAL and not label and not source and (named := _SPECIMEN_AS_PLACE.get(words(row.get("Environment (Broad Scale)") or ""))):
        return named
    if group == "Human" and label == "milk":
        return "human milk"
    if group == "Animal" and _SURROUNDINGS.search(label) and not _SURROUNDINGS.search(words(_text(row, "Isolation Source", "Sample Type", "Isolation Site"))):
        # "Seawater" beside a snail or "farm soil" beside beetle eggs is where the animal lived; the medium keeps it.
        return ""
    if not label and _RHIZOSPHERE_MISSPELLED.search(source):
        return "rhizosphere soil"
    if group not in _PERSON_OR_ANIMAL:
        if group == "Plant" and not label and _named_by_host(row):
            return _first(_PLANT_NAMES, words(row.get("Isolation Source") or row.get("Host"))) or None
        return None
    if label == "oral specimen" and (medium := str(row.get("Environment_Medium_SD") or "")) in {"saliva", "dental plaque", "dental calculus"}:
        return medium
    if label and _STOOL_OR_RECTAL.search(source):
        return "gut sample (material not stated)"
    if label and re.search(r"swab|specimen", label) and re.search(r"\bswabs?\b|\bscreen\w*|/", source) and _HEAD.search(source) and _LOWER.search(source):
        return "swab (site not stated)" if re.search(r"\bor\b", source) else "swab (several body sites)"
    if not label and group == "Human" and re.search(r"^drainage$", source):
        return "ear specimen" if "otitis" in words(row.get("Host Disease") or "") else "body fluid/aspirate (not specified)"
    if label == "wound exudate/discharge" and not _WOUND.search(source):
        return _first(_DISCHARGE, source) or ("body fluid/aspirate (not specified)" if _DRAINED.search(source) else None)
    if label == "environmental surface/swab" and _DRAINED.search(source) and not re.search(r"\b(?:room|rm|sink|floor|shower|kitchen|ward)\b", source):
        return "body fluid/aspirate (not specified)"
    if label in {"swab (site not stated)", "skin swab", "wound/lesion swab"} and _ABSCESS.search(source):
        return "pus/abscess material"
    if label == "swab (site not stated)":
        return _first(_SWAB_OF, source) or None
    if label == "feces/stool" and _GUT_NOT_FECES.search(source) and not _SAYS_FECES.search(_text(row, "Isolation Source", "Sample Type", "Isolation Site", "Environment Medium", "Environment (Local Scale)", "Environment (Broad Scale)")):
        return "gut content"
    if label == "urine" and _URINE_CATHETER.search(source):
        return "medical device/catheter"
    if label == "edible offal" and group == "Animal":
        return next((organ for word, organ in _ORGAN_OF_ANIMAL.items() if word in source), None)
    if not label and source:
        site = words(row.get("Isolation Site") or "")
        if re.search(r"^bld\b|^wb\b|^wb-", site):
            return "blood"
        return (_first(_ANIMAL_NAMES, source) if group == "Animal" else "") or _first(_CLINICAL_NAMES, source) or None
    return None


# --- gut, cecum and rumen: contents or only the organ ------------------------------------------------------------------
# "Human gut metagenome" names the organ. Contents are given only when the submitter wrote contents, digesta, fluid or the like.
_ORGAN_SAMPLE = {"gut content": "gut", "cecal content": "cecal", "rumen content": "rumen"}
_CONTENTS = _rx(r"\bcontents?\b|\bdigesta\b|\blum(?:en|inal)\b|\bchym[eu]s?\b|\bfluids?\b|\bjuices?\b|\baspirates?\b|\blavage\b|\bmatter\b|\beffluent\b")
_RUMEN_CONTENTS = _rx(r"\bliquor\b|\bliquid\b|\bsolid\b|\bfib(?:er|re)[- ]?(?:attached|adherent)\b")
# The ceca that inspectors take at slaughter are emptied: "Animal-Cattle-Dairy Cow (cecal)" is content.
_SLAUGHTER_CECAL = _rx(r"^animal ?-.*\(cecal\)|^cecal (?:dairy cow|beef cow|steer|heifer|sow|market swine|market hog|lamb|goat|sheep|veal|young (?:chicken|turkey))s?$")
_ORGAN_TISSUE = _rx(r"\btissues?\b|\bbiops\w*|\bmucosae?\b|\bepithelium\b")
_ENRICHED = _rx(r"\benrichment culture inoculated\b|\bmini-?bioreactors?\b")
_ORGAN_COLUMNS = ("Isolation Source", "Isolation Site", "Sample Type", "Environment Medium", "Environment (Local Scale)", "Environment (Broad Scale)", "Host", "Submitted Host Description")


def organ_only(row: Mapping[str, Any], label: str) -> str:
    """The label for a gut, cecum or rumen whose contents nobody mentions; any other label comes back as it is."""
    organ = _ORGAN_SAMPLE.get(label)
    if not organ:
        return label
    text = " ; ".join(str(row.get(column) or "").replace("_", " ").lower() for column in _ORGAN_COLUMNS)
    if _ENRICHED.search(text):
        return ""
    if _CONTENTS.search(text) or (organ == "rumen" and _RUMEN_CONTENTS.search(text)) or _SLAUGHTER_CECAL.search(str(row.get("Isolation Source") or "").lower()):
        return label
    if _ORGAN_TISSUE.search(text):
        return "biopsy/tissue" if organ == "rumen" else "intestinal tissue"
    return f"{organ} sample (material not stated)"


# --- the group ------------------------------------------------------------------------------------------------------
_PET_FOOD = _rx(r"\b(?:pet|cat|dog) foods?\b|\braw (?:pet|cat|dog)\b.*\bfood\b|\bpet food ingredient\b|\bkibble\b|\bpet treats?\b")
_WET_GROUND = _rx(r"^(?:[\w-]+ ){0,4}(?:wetland|lake|bulk|marsh) soils?\b|^soil samples? from\b|\bbulk soil\b")
_FARM = _rx(r"^(?:(?:the|surfaces?|environment|floor|dust|local|commercial|large-scale|industrial|intensive|backyard)(?: of| from| in)? )*(?:\w+ )?(?:poultry|chicken|broiler|layer|pig|swine|hog|cattle|cow|dairy|beef|duck|turkey|sheep|goat|livestock|fish|shrimp)(?: \w+)? ?(?:farms?|facilit(?:y|ies)|sheds?|barns?|production (?:facility|system|settings?)|houses?|coops?|pens?)(?: environment| surfaces?| boot swabs?)?(?: ?\d+)?$|^cow ?(?:shed|house)\b.*$|\bshed overboots?$")
_SLAUGHTER = _rx(r"^(?:\w+ ){0,3}(?:slaughter ?houses?|slughterhouses?|abattoirs?|processing plants?|cook plant \w+)(?: environment| surfaces?| (?:\w+ ){0,2}(?:tables?|walls?|floors?|doors?|kni(?:fe|ves)|belts?|drains?))?$|\bcook plant\b.*\bdrain\b")
_HOT_SPRING = _rx(r"\bhot[- ]?springs?\b|\bgeothermal spring\b")
_COLD_WATER = _rx(r"\bcold\b|\blake\b|\briver\b|\bsaline spring\b")
_FACILITY_SITE = _rx(r"^facility \w+$")
_FACILITY_NAME = _rx(r"\b(?:hospitals?|clinics?|medical cent(?:er|re)s?|health ?care|facilit(?:y|ies)|infirmary)\b")
_ROTTEN = _rx(r"^(?:rot|rotten|rotting) (?!.*\b(?:market|retail|store)\b)")
_OF_THE_LIVING = _rx(r"\b(?:fa?eces|fa?ecal|stools?|rectal|cloacal?|anal|cecal|ceca|cecum|intestin\w*|urine|liver|lungs?|spleen|blood|nasal|tissues?|organs?|carcass\w*)\b")


_CARE_PLACE = _rx(r"\bhospitals?\b|\bs?icu\b|\bblood bank\b|\bveterinary practice\b|\bpatients?\b")
_MEAT_SOLD = _rx(r"\bmeat\b(?! (?:chicken|duck|type))|\bretail\b|\bcooked\b|\bshucked\b")
_INOCULATED = _rx(r"\benrichment culture inoculated with (?:super|meal)worm\b")
_WORKER = _rx(r"\bworkers?\b|\bemployees?\b|\bmilkers?\b|\bfarmers?\b")
_STALL = _rx(r"^swab (?:- )?(?:pig|calf|cow) (?:feeder|toy|pen|drinker|waterer)\b|^sponge\b(?! (?:tissue|feces))|^stall\b|^swiffer\b|\bshed\b|\bcoup\b|\bhabitat\b|\bbedding\b|\blitter\b|^self breeding pig farm$")


def _food_of(row: Mapping[str, Any]) -> str:
    """The food group of the animal that the meat comes from."""
    host, genus = str(row.get("Host_SD") or ""), str(row.get("Host_Genus") or "")
    if genus in {"Bos"}:
        return "beef/meat product"
    if genus == "Sus":
        return "pork/meat product"
    if genus == "Meleagris":
        return "turkey meat/product"
    if host == "Aves" or genus in {"Gallus", "Anas", "Anser", "Cairina"}:
        return "poultry meat/product"
    if host in {"Actinopterygii", "Decapoda", "Ostreidae", "Bivalvia"} or row.get("Host_Class") in {"Actinopteri", "Actinopterygii", "Malacostraca", "Bivalvia"}:
        return SEAFOOD
    return "meat product"


def _living_animal(row: Mapping[str, Any]) -> str:
    disease = str(row.get("Host_Disease_SD") or "")
    ill = disease not in {"", "healthy/no disease reported"} or row.get("Host_Health_State_SD") == "diseased"
    return ANIMAL_CLINICAL if ill else ANIMAL


def _source(row: Mapping[str, Any]) -> str:
    """The label the whole phrase means, or an empty string when the present one stands."""
    label = str(row.get("Isolation_Source_SD") or "")
    group, kind, source = CATEGORY_BY_LABEL.get(label, ""), host_kind(row), words(_text(row, "Isolation Source"))
    given = words(row.get("Submitted Source Type") or "")
    if label == "built environment" and re.search(r"\bvet(?:erinary)? hos(?:pital)?\b", words(_text(row, "Environment (Broad Scale)", "Environment (Local Scale)"))):
        return HEALTHCARE
    if label == AGRICULTURAL and not source and kind in {"animal", "plant"} and not words(_text(row, "Environment (Broad Scale)", "Environment (Local Scale)", "Environment Medium")):
        # Only the form for farm samples was chosen; the host says what it is.
        return _living_animal(row) if kind == "animal" else PLANT
    if label == "built environment" and _CARE_PLACE.search(_places(row)):
        return HEALTHCARE
    if kind == "animal" and label in {"", ANIMAL} and not source and (meat := _MEAT_SOLD.search(words(_text(row, "Host", "Sample Type")))):
        return _food_of(row) if meat else ""
    if label == COMBINED and str(row.get("Sample_Type_SD") or "") == "milk":
        return "dairy food"
    if label == COMBINED and str(row.get("Sample_Type_SD") or "") in {"rumen content", "rumen sample (material not stated)", "cloacal swab", "cloacal specimen"}:
        return _living_animal(row)
    if label == COMBINED and str(row.get("Sample_Type_SD") or "") in {"hydrothermal fluid", "produced water/fracturing fluid"}:
        return GROUND
    if label == OTHER_HOST and str(row.get("Sample_Type_SD") or "") == "seawater" and re.search(r"\bkelp forest\b", words(_text(row, "Environment (Local Scale)"))) and is_missing(row.get("Host")):
        return MARINE
    if not source or not label:
        return ""
    if _INOCULATED.search(source):
        return "culture"
    if group == "Food" and str(row.get("Sample_Type_SD") or "") == "animal feed" and label != "animal feed":
        return "animal feed"
    if label == "meat product" and kind == "animal":
        return _food_of(row)
    if label == "wastewater/organic waste" and re.search(r"^water from a groundwater well\b", source):
        return GROUND
    if label in {AGRICULTURAL, FOOD_PROCESSING} and kind == "human" and (given == "human" or _WORKER.search(source)):
        return human_status(row)
    if label in {ANIMAL, ANIMAL_OR_FOOD} and given == "environmental" and _STALL.search(source) and not _OF_THE_LIVING.search(source):
        return AGRICULTURAL
    if group == "Food" and _PET_FOOD.search(source):
        return "animal feed"
    if given == "animal" and label == ANIMAL_OR_FOOD and not _FARM.search(source) and not _SLAUGHTER.search(source):
        return _living_animal(row)
    if given == "animal" and label == COMBINED:
        return _living_animal(row)
    if given == "human" and label == COMBINED and _OF_THE_LIVING.search(source):
        return human_status(row)
    if kind in {"", "animal"} and label in {ANIMAL, ANIMAL_CLINICAL, ANIMAL_OR_FOOD, "poultry meat/product", SEAFOOD, "meat product", "pork/meat product"} and is_missing(row.get("Isolation Site")) and is_missing(row.get("Host")) and not _OF_THE_LIVING.search(words(row.get("Sample Type") or "")):
        if _FARM.search(source):
            return AGRICULTURAL
        if _SLAUGHTER.search(source):
            return FOOD_PROCESSING
    if label == FRESH and (_WET_GROUND.search(source) or (re.search(r"\bsoils?\b", source) and not re.search(r"\bsediments?\b|\bpond\b|\bwater column\b", source))):
        return SOIL  # soil of a river bank, a bog or a wetland is soil
    if label == FRESH and _HOT_SPRING.search(" ; ".join(words(row.get(column) or "") for column in ("Isolation Source", "Submitted Metagenome Source", "Environment (Broad Scale)", "Environment (Local Scale)"))) and not _COLD_WATER.search(source):
        return GEOLOGIC
    if label == "healthcare facility" and kind == "human":
        # "Hospital" with a human host: the genome is from a person there, not from the building.
        return human_status({**row, "Isolation Source": _FACILITY_NAME.sub(" ", source)})
    if label == "healthcare facility" and kind == "animal" and not re.search(r"\b(?:mattress|garbage|floor|surface)\b", source):
        return _living_animal(row)
    if label in {HEALTHCARE, "healthcare facility"} and _FACILITY_SITE.search(source) and not is_missing(row.get("Isolation Site")) and kind == "human":
        return human_status(row)
    if label in {ANIMAL} and kind == "animal":
        if str(row.get("Host_Disease_SD") or "") not in {"", "healthy/no disease reported"} or row.get("Host_Health_State_SD") == "diseased":
            return ANIMAL_CLINICAL
    if label == "human material (clinical status not stated)":
        status = human_status(row)
        return status if status != label and not re.fullmatch(r"(?:un|not )?available|urea|other|tba", words(row.get("Host Disease") or "")) else ""
    if label == "plant/produce food product" and kind == "plant" and _ROTTEN.search(source):
        return PLANT
    if label in {PLANT_OR_FOOD} and given == "environmental" and kind == "plant":
        return PLANT
    return ""


# --- the health of the host and the site ----------------------------------------------------------------------------
_CARRIED = _rx(r"\b(?:asymptomatic\w*|coloni[sz]\w*|carriers?|carriage|screening|surveillance|healthy|no disease|non[- ]?clinical|not diseased|convalescent)\b")

_IN_AN_ABSCESS = _rx(r"\babs[cs]?es+\w*|\babces\w*|\babsc\b")
_SITE_OF_SAMPLE = {
    "gastrointestinal tract": ("feces/stool", "fecal swab", "gut content", "cecal content", "rumen content", "gut sample (material not stated)", "cecal sample (material not stated)", "rumen sample (material not stated)", "gastric contents", "gastric tissue/biopsy", "intestinal tissue"),
    "rectum/perianal region": ("rectal/perianal swab", "rectal/perianal specimen"),
    "cloaca": ("cloacal swab", "cloacal specimen"),
    "urogenital tract": ("urine", "vaginal specimen", "vaginal swab", "cervical specimen", "cervical swab", "urethral specimen", "urethral swab", "genital/reproductive tract specimen", "genital/reproductive tract swab", "semen", "menstrual fluid"),
    "respiratory tract": ("sputum", "respiratory specimen", "respiratory swab"),
    "lower respiratory tract/bronch/pleural cavity": ("bronchoalveolar lavage fluid", "tracheal/bronchial aspirate", "tracheal/bronchial specimen", "tracheal/bronchial swab", "lung tissue", "pleural fluid"),
    "nasopharynx/oropharynx": ("nasopharyngeal specimen", "nasopharyngeal swab", "throat/oropharyngeal specimen", "throat/oropharyngeal swab"),
    "nasal cavity/sinus/upper respiratory tract": ("nasal specimen", "nasal swab"),
    "oral cavity": ("oral specimen", "oral swab", "saliva", "dental plaque", "dental calculus", "dental tissue/root canal"),
    "skin/body surface": ("skin specimen", "skin swab"),
    "wound": ("wound/lesion specimen", "wound/lesion swab"),
    "breast": ("human milk",),
    "organ/tissue site": ("bile", "liver tissue", "kidney tissue", "spleen tissue", "heart tissue", "brain tissue", "bone tissue", "bone marrow", "lymph node", "synovial/joint fluid", "peritoneal/ascitic fluid", "eye specimen", "eye swab", "ear specimen", "ear swab", "placental/fetal tissue"),
}
SITE_OF_SAMPLE = {sample: site for site, samples in _SITE_OF_SAMPLE.items() for sample in samples}


def _health(row: Mapping[str, Any]) -> str:
    """A named illness means a diseased host, unless the record speaks of carriage or health."""
    disease, group = str(row.get("Host_Disease_SD") or ""), str(row.get("Source_Category_SD") or "")
    if str(row.get("Host_Health_State_SD") or "") or group not in {"Human", "Animal", "Plant"}:
        return ""
    said = _text(row, "Host Disease", "Host Health State", "Isolation Source", "Submitted Host Description")
    if re.search(r"^(?:health?y?|healty|heathy|healthly?)$", words(row.get("Host Health State") or "") or words(row.get("Host Disease") or "")):
        return "healthy"
    if re.search(r"^(?:very |severely )?(?:ill|sick)$", words(row.get("Host Health State") or "")):
        return "diseased"
    if disease and disease != "healthy/no disease reported":
        return "" if _CARRIED.search(said) else "diseased"
    if group == "Animal" and host_kind(row) == "animal" and _ILL.search(words(_text(row, "Isolation Source"))) and not re.search(r"\b(?:tolerant|resistant|not|non|un)[- ]?(?:diseased|infected)\b|\bhealthy\b", said):
        return "diseased"
    return ""


_VENT = _rx(r"\bhydrothermal (?:vents?|deposits?|chimneys?|seeps?|plumes?|vent\w*)\b|\bblack smokers?\b|\bhydrothermally active\b")
_PATIENTS = re.compile(r"([a-z][a-z' -]{5,60}?) patients?\b")


def _medium(row: Mapping[str, Any], label: str) -> str:
    if row.get("Source_Category_SD") == "Human" and label.startswith("plant "):
        return ""  # "grass" beside a human gut metagenome
    if label in {"soil", "sediment", "seawater"}:
        if label == "soil" and _FARMED.search(_places(row)):
            return "agricultural soil"
        if label == "seawater" and re.search(r"\bbrackish\b", _places(row)):
            return "estuarine/brackish water"
        if _UNDERGROUND.search(_places(row)):
            return "groundwater/aquifer sediment" if label == "sediment" else "saline water" if label == "seawater" else label
    if label and re.search(r"\bsoil or sediment\b", words(_text(row, "Isolation Source"))):
        return "environmental material (type not stated)"
    return label


def _disease_of_patients(row: Mapping[str, Any]) -> str:
    """"Ankylosing spondylitis patient" was written as the environment."""
    if re.search(r"healthy|asymptomatic|control", _text(row, "Environment (Broad Scale)", "Environment (Local Scale)", "Environment Medium", "Host Health State", "Isolation Source")):
        return ""
    named = {name for text in (row.get("Environment (Broad Scale)"), row.get("Environment (Local Scale)")) for match in _PATIENTS.findall(str(text or "").lower()) for name in diseases_in(match)}
    return named.pop() if len(named) == 1 else ""


@functools.lru_cache(maxsize=1)
def _word_corrections() -> dict[tuple[str, str], tuple[tuple[re.Pattern[str], str], ...]]:
    """"Palm oil" is no hand and "pre-chill" no chili. For a sample or a site, the words that mean something else or nothing."""
    found: dict[tuple[str, str], list[tuple[re.Pattern[str], str]]] = {}
    with (_FILE.parent / "sample_word_corrections.csv").open(encoding="utf-8", newline="") as handle:
        for line in csv.DictReader(handle):
            found.setdefault((line["field"], line["label"]), []).append((re.compile(line["pattern"], re.I), line["name"]))
    return {key: tuple(rules) for key, rules in found.items()}


_WORD_COLUMNS = ("Isolation Source", "Host", "Sample Type", "Isolation Site", "Environment Medium", "Environment (Local Scale)", "Environment (Broad Scale)", "Submitted Food Product")


def _corrected_word(row: Mapping[str, Any], column: str) -> str | None:
    rules = _word_corrections().get((column, str(row.get(column) or "")), ())
    text = " ; ".join("" if is_missing(row.get(name)) else str(row.get(name)).strip() for name in _WORD_COLUMNS) if rules else ""
    return next((name for pattern, name in rules if pattern.search(text)), None)


def _not_about_the_host(row: Mapping[str, Any]) -> bool:
    """A "control soil" or a "control strain" is not a healthy host, "none provided" says nothing, and "non-CF" is no illness."""
    state, stated = str(row.get("Host_Health_State_SD") or ""), words(_text(row, "Host Disease", "Host Health State"))
    if state == "healthy":
        return bool(re.search(r"^(?:none (?:provided|given|listed)|in[cf]+ection control|nasal sample)$", stated)) or (not stated and str(row.get("Source_Category_SD") or "") not in {"Human", "Animal", "Plant"})
    return state == "diseased" and not str(row.get("Host_Disease_SD") or "") and bool(re.search(r"^non[- ]?cf\b", stated or words(_text(row, "Isolation Source"))))


def review(row: dict[str, Any], put: Any, *, broad: Any, group_of: Any) -> None:
    """Last reading of one record. `put` writes a label together with its method."""
    known = reviewed(row)
    if row.get("Source_Category_SD") == "Human" and not str(row.get("Host_Disease_SD") or "") and (disease := _disease_of_patients(row)):
        put(row, "Host_Disease_SD", disease, "patient_in_environment")
        row["Host_Disease_SD_Broad"] = broad(disease)
    if health := _health(row):
        put(row, "Host_Health_State_SD", health, "named_illness")
        row["Host_Health_State_SD_Broad"] = broad(health)
    if _not_about_the_host(row):
        put(row, "Host_Health_State_SD", "", "missing")
        row["Host_Health_State_SD_Broad"] = ""
    label, method = (known.get("isolation_source") or "", METHOD) if known.get("isolation_source") else (_source(row), IN_WORDS)
    if label == ANIMAL:
        label = _living_animal(row)
    if label and label != str(row.get("Isolation_Source_SD") or ""):
        put(row, "Isolation_Source_SD", label, method)
        row["Isolation_Source_SD_Broad"] = broad(label)
        row["Source_Category_SD"], row["Source_Category_SD_Method"] = CATEGORY_BY_LABEL.get(label, ""), "isolation_source"
    if known.get("sample_type"):
        sample, method = ("" if known["sample_type"] == "none" else known["sample_type"]), METHOD
    else:
        sample, method = _sample(row), "sample_material"
    if sample is not None and sample != str(row.get("Sample_Type_SD") or ""):
        put(row, "Sample_Type_SD", sample, method if sample else "missing")
        row["Sample_Type_SD_Broad"] = group_of(sample)
    for column in ("Sample_Type_SD", "Environment_Medium_SD"):
        present = str(row.get(column) or "")
        if (label := organ_only(row, present)) != present:
            put(row, column, label, "missing" if not label else "sample_material" if column == "Sample_Type_SD" else str(row.get(f"{column}_Method") or ""))
            row[f"{column}_Broad"] = group_of(label)
    if not known.get("sample_type") and (label := _corrected_word(row, "Sample_Type_SD")) is not None:
        put(row, "Sample_Type_SD", label, "sample_material" if label else "missing")
        row["Sample_Type_SD_Broad"] = group_of(label)
    if (label := _corrected_word(row, "Isolation_Site_SD")) is not None:
        put(row, "Isolation_Site_SD", label, "sample_type" if label else "missing")
        row["Isolation_Site_SD_Broad"] = broad(label) if label else ""
    medium = str(row.get("Environment_Medium_SD") or "")
    for label in [_medium(row, medium)]:
        if label != medium:
            put(row, "Environment_Medium_SD", label, "sampled_material" if label else "missing")
            row["Environment_Medium_SD_Broad"] = group_of(label)
    if row.get("Source_Category_SD") == "Natural environment" and not str(row.get("Environment_Local_Scale_SD") or "") and _VENT.search(_places(row)):
        # A vent at sea keeps the source "marine/coastal environment"; this field tells it from open water.
        put(row, "Environment_Local_Scale_SD", "hydrothermal vent", "context_dictionary")
    if str(row.get("Sample_Type_SD") or "") == "swab (several body sites)" or (_HEAD.search(words(_text(row, "Isolation Source"))) and _LOWER.search(words(_text(row, "Isolation Source"))) and row.get("Sample_Type_SD") == "swab (site not stated)"):
        put(row, "Isolation_Site_SD", "", "missing")
        row["Isolation_Site_SD_Broad"] = ""
    if row.get("Source_Category_SD") in _PERSON_OR_ANIMAL and not str(row.get("Isolation_Site_SD") or ""):
        sample = str(row.get("Sample_Type_SD") or "")
        # Pus may come from a wound, an ear or an abscess, so only the word abscess names the place.
        if site := "abscess" if sample == "pus/abscess material" and _IN_AN_ABSCESS.search(words(_text(row, "Isolation Source", "Sample Type"))) else SITE_OF_SAMPLE.get(sample, ""):
            put(row, "Isolation_Site_SD", site, "sample_type")
            row["Isolation_Site_SD_Broad"] = broad(site)
    if row.get("Isolation_Source_SD") == "water (type not stated)" and row.get("Source_Category_SD") == "Natural environment" and not re.search(r"\bcanals?\b|\bcreek\b|\bnatural\b|\boutdoor\b", _places(row)):
        # Water alone may come from a tap as well as from a lake.
        row["Source_Category_SD"] = "Environment type not stated"
