"""What the record says outside the field that should say it.

In the blind test of 10,000 random genomes (docs/BLIND_TEST_10000.md) more than half of the mistakes were empty labels
whose answer stood in the title or description ("isolated from a patient with sepsis"), in the sample itself (tissue is a
tissue site), or in the name of NCBI's sample form. This step fills such gaps and never replaces a submitted value.
A title about a whole project is read with care: only words about this host or this specimen count.
"""

from __future__ import annotations

import re
from typing import Any, Mapping

from host_disease import GENERIC, diseases_in
from sample_material import words
from source_category import HUMAN_CLINICAL, HUMAN_NON_CLINICAL, HUMAN_NOT_STATED, _text, human_status
from submitted_record import is_missing
import rare_wordings
import screen_corrections
import second_test_corrections

TITLE = "biosample_title"
_rx = lambda pattern: re.compile(pattern, re.I)

# --- title and description --------------------------------------------------------------------------------------------
_FORM = _rx(
    r"pathogen: (?:clinical or host[- ]associated|environmental/food/other) sample (?:from|-)[^;|]*|\bthis sample represents a[^.]*\.?|keywords: \S+|"
    r"\b(?:m\.?|mycobacterium) ?tuberculosis(?: complex)?\b|\b(?:c(?:lostridi(?:um|oides))?\.?) ?difficile\b|\b(?:klebsiella|streptococcus|mycoplasma|chlamydia|haemophilus) \w+|\b[kshc]\. ?(?:pneumoniae|influenzae)\b|\bgtdb taxonomy\S*|\bd__\S+.*"
)


def about(row: Mapping[str, Any]) -> str:
    """Title and description without the words of NCBI's forms and without the organism's own name."""
    title, text = (("" if is_missing(row.get(name)) else str(row.get(name))) for name in ("BioSample Title", "BioSample Description"))
    text = title[:220] if text.strip() == title.strip() else f"{title[:220]} ; {text[:320]}"
    text = _FORM.sub(" ", text)
    for name in sorted(set(re.findall(r"[a-z]{5,}", str(row.get("Organism Name") or "").lower())) - {"human", "group"}, key=len, reverse=True):
        text = re.sub(rf"\b{name}\b", " ", text, flags=re.I)
    return re.sub(r"\s+", " ", text).strip().lower()


_PERSON = r"(?:patients?|persons?|infants?|child(?:ren)?|newborns?|neonates?|volunteers?|donors?|wom[ae]n|m[ae]n|adults?)"
_FROM_A_PERSON = _rx(
    rf"(?:^|; )human$|(?:^|; )human[, ]+(?:stool|blood|feces|faeces|urine|sputum)$|"
    rf"\b(?:isolat\w+|obtained|collected|recovered|cultured|derived|strains?|swab|sample|isolate|sequenced isolate) (?:was |were )?(?:from|of) (?:an? |the |one )?(?!.{{0,40}}\b(?:environment|room|ward)\b)(?:[\w-]+ ){{0,6}}?{_PERSON}\b|"
    r"\bhuman (?:f(?:a)?ecal|gut|stool|oral|skin|vaginal|nasal|blood|urine|sputum|clinical|intestinal|f(?:a)?eces) (?:\w+ ){0,2}(?:isolates?|samples?|strains?|microbiome|microbiota|genomes?|culture)\b|\bfrom (?:the )?human (?:gut|stool|f(?:a)?eces|blood|skin|oral|vagina|urine|intestine)\b"
)
_OTHER_CREATURE = _rx(
    r"\b(?:mouse|mice|murine|rats?|pigs?|swine|porcine|cows?|cattle|bovine|calves|calf|chickens?|poultry|birds?|avian|dogs?|canine|cats?|feline|horses?|equine|sheep|goats?|animals?|veterinary|zoonotic|plants?|insects?|fish|"
    r"food|milk|meat|soil|water|sewage|environment\w*|humani[sz]ed|non-?human|monkeys?|macaques?|primates?|rabbits?|mutants?|transconjugants?|evolved|laboratory)\b"
)
_BODY_TEXT = _rx(r"\b(?:swabs?|stools?|f(?:a)?eces|f(?:a)?ecal|blood|urine|sputum|csf|cerebrospinal fluid|wounds?|biops\w*|pus|abscess|plaque|calculus|saliva|vagina\w*|throat|nasophary\w*|clinical|patients?|lavage)\b")


def person_in_text(row: Mapping[str, Any]) -> str:
    """The words that show that the sample is from a person, when no field names a host."""
    if not is_missing(row.get("Host")):
        return ""
    source = "" if is_missing(row.get("Isolation Source")) else str(row.get("Isolation Source"))
    if re.fullmatch(r"(?:human |mother'?s )?breast ?milk", source.strip(), re.I) and not _OTHER_CREATURE.search(about(row)):
        return source
    if re.search(r"\bhuman (?:reproductive|digestive|respiratory|excretory) system\b", _text(row, "Environment (Broad Scale)", "Environment (Local Scale)")):
        return "human body system"
    if source and not _BODY_TEXT.search(source):
        return ""
    if str(row.get("Submitted Source Type") or "").strip().lower() in {"food", "environmental", "animal", "animal feed"}:
        return ""
    if not is_missing(row.get("Submitted Metagenome Source")) and not _BODY_TEXT.search(source):
        return ""
    text = about(row)
    match = _FROM_A_PERSON.search(text)
    return match[0] if match and not _OTHER_CREATURE.search(text) and not _OTHER_CREATURE.search(source) else ""


POULTRY = _rx(r"^(?:raw |fresh |frozen |retail )*poultry(?: ?-? ?(?:raw |fresh )?(?:meat|sample|feces|faeces|cloacal swab|caecum|cecum))?$")


def poultry(row: Mapping[str, Any]) -> bool:
    """Poultry is some kind of bird, as "fish" is some kind of fish."""
    return is_missing(row.get("Host")) and bool(POULTRY.search(str(row.get("Isolation Source") or "").strip()))


# The specimen, only in words that speak of it as this genome's sample.
_OF = r"(?:from|of) (?:an? |the |human |patient'?s? |\w+ ){0,2}"
_SPECIMENS = tuple((_rx(pattern), label) for pattern, label in (
    (r"\bblood ?cultures?\b|\bblood samples?\b|\bblood isolates?\b|\bisolat\w+ from (?:\w+ ){0,2}blood\b|(?:^|; )human[, ]+blood$", "blood"),
    (r"\bf(?:ae|e|a|aca)c?(?:al|eal|ael) (?:\w+ )?(?:samples?|isolates?|specimens?)\b|\bfa?ecal (?:\w+ )?(?:samples?|isolates?|specimens?)\b|\bfacael sample\b|\b(?:stool|fa?eces) (?:samples?|isolates?|specimens?)\b|\bisolat\w+ from (?:\w+ ){0,2}(?:stools?|fa?eces)\b|(?:^|; )(?:human|goat|cow|cattle|pig|chicken|dog|cat|sheep|horse)?[, ]*(?:stool|fa?eces)$|\bstrains? from fa?eces\b", "feces/stool"),
    (r"\brectal swabs?\b(?! or)", "rectal/perianal swab"), (r"\bnasopharyngeal swabs?\b", "nasopharyngeal swab"), (r"\b(?:throat|oropharyngeal) swabs?\b", "throat/oropharyngeal swab"),
    (r"\b(?:nasal|nose) swabs?\b", "nasal swab"), (r"(?:^|; )urine(?: \(\w+\))?$|\burine (?:samples?|cultures?|isolates?)\b|\bisolat\w+ from (?:\w+ ){0,2}urine\b", "urine"),
    (r"\btrache(?:al|a) (?:wash|aspirates?|secretions?)\b", "tracheal/bronchial aspirate"), (r"\bsputum (?:samples?|isolates?|cultures?)\b|\bisolat\w+ from (?:\w+ ){0,2}sputum\b", "sputum"),
    (r"\bsaliva samples?\b", "saliva"), (r"\bcerebrospinal fluid\b|\bcsf (?:samples?|isolates?|cultures?)\b", "cerebrospinal fluid"), (r"\bwound swabs?\b|\bswabs? from (?:\w+ ){0,2}wounds?\b", "wound/lesion swab"),
))
_SAYS_NO_SPECIMEN = _rx(r"^(?:humans?|homo sapiens|patients?(?: .*)?|clinical(?: (?:isolates?|samples?|specimens?|strains?|material))?|screening(?: samples?)?|(?:domestic )?(?:cat|dog|horse|pig|cow|chicken|cattle)|animals?|hospital|isolates?|culture)$")
_BODY_GROUPS = {"Human", "Animal", "Host type not stated"}


def _specimen(row: Mapping[str, Any]) -> str:
    group = str(row.get("Source_Category_SD") or "")
    source = "" if is_missing(row.get("Isolation Source")) else str(row.get("Isolation Source")).strip()
    if str(row.get("Sample_Type_SD") or "") or group not in _BODY_GROUPS | {""} or (source and not _SAYS_NO_SPECIMEN.search(source) and source.lower() != str(row.get("Country") or "").lower()):
        return ""
    site = words(row.get("Isolation Site") or "")
    if re.fullmatch(r"bld|bloods?", site):
        return "blood"
    text = about(row)
    if re.search(r"\b(?:rats?|mouse|mice|spiked|contaminat\w*|agar|blood[- ]?stream model)\b", text) and group != "Animal":
        return ""
    found = {label for pattern, label in _SPECIMENS if pattern.search(text)}
    return found.pop() if len(found) == 1 else ""


# --- surfaces, ice and rinses -----------------------------------------------------------------------------------------
_SURFACE = _rx(
    r"^(?!.*\b(?:drains?|water|soil|sinks?|dust|air|feces|litter|food|swabs? of (?:hand|skin))\b)(?:.*\b(?:surfaces?|walls?|floors?|tables?|telephones?|gowns?|gloves?|boot(?:ie)?s?(?: covers?)?|door(?:knob|s| handle)?|bed ?rails?|bedside|keyboards?|conveyors?|slicers?|knife|knives|handrails?|cutting boards?|seat pocket)\b.*)$"
)
_SURFACE_GROUPS = {"Healthcare environment", "Farm and food production", "Environment type not stated", "Wastewater and engineered"}
_CARCASS_RINSE = _rx(r"\bcarcass(?:es)? (?:rinse|rinsate|sponge|swab|wash)\w*|\brins(?:e|ate)[ -]+(?:of )?(?:\w+ )?carcass\w*|\bpoultry rinse\b|\bwhole bird rinse\b")
_ICE = _rx(r"\bglaci\w*|\bcryoconite\b|\bsnow\b|\bice (?:cores?|sheet|shelf|cap)\b|\bsurface ice\b")
_NOT_ICE = _rx(r"\bsoils?\b|\bforefield\b|\bmoraine\b|\bpermafrost\b|\bsediment\w*|\btill\b|\bsea ice\b|\brocks?\b|\bforeland\b|\bmarine\b|\bsea\b")
_OPEN_SEA = _rx(r"\b(?:ocean|tara|atlantic|pacific)\b")
_WATER_WORD = _rx(r"^(?:water|aquatic)$")


# --- the place in the body ----------------------------------------------------------------------------------------------
_SITE = {
    "cerebrospinal fluid": "sterile body site", "sterile site specimen": "sterile body site",
    "biopsy/tissue": "organ/tissue site", "sponge tissue": "organ/tissue site", "coral tissue": "organ/tissue site", "gill": "organ/tissue site", "muscle tissue": "organ/tissue site",
    "milk": "breast", "abscess": "abscess",
}
_PACKAGE_SITE = {"vaginal": "urogenital tract", "gut": "gastrointestinal tract", "oral": "oral cavity", "skin": "skin/body surface"}
_SITE_WORDS = tuple((_rx(pattern), site) for pattern, site in (
    (r"^(?:utis?|urosepsis|urinary tract infections?)$", "urogenital tract"), (r"\bphar[yi]gn\w*|\bnasophar[yi]?g\w*|\bnasophaynx\b", "nasopharynx/oropharynx"), (r"\banorectal\b|^rectal screening$", "rectum/perianal region"),
    (r"^sstis?$|\bbeard\b|\bpaw\b|\bforearm\b|\bhallux\b", "skin/body surface"), (r"\bulceral\b|\bburns?\b", "wound"), (r"^upper respirat\w* tract$", "nasal cavity/sinus/upper respiratory tract"),
))
_MORE_THAN_ONE = _rx(r"\bor\b|/|,|\band\b|\bthroat\b|\borophar\w*|\bnas\w+")


def _site(row: Mapping[str, Any]) -> str | None:
    group, present, sample = (str(row.get(name) or "") for name in ("Source_Category_SD", "Isolation_Site_SD", "Sample_Type_SD"))
    source = _text(row, "Isolation Source")
    if group == "Food" and present == "skin/body surface" and re.search(r"\b(?:with|without) skin\b|\bskin[- ](?:on|less)\b", source):
        return ""
    if sample == "sputum" and present in {"", "respiratory tract"} and not _MORE_THAN_ONE.search(source):
        return "lower respiratory tract/bronch/pleural cavity"
    if present == "gastrointestinal tract" and (sample in {"gastric contents", "gastric tissue/biopsy"} or re.search(r"^(?:human )?(?:stomach|gastric (?:mucosa|biops\w*|antrum|corpus|body|tissue))$", source)):
        return "stomach"
    if present or group not in _BODY_GROUPS:
        return None
    for text in (source, _text(row, "Isolation Site"), "rectal screening" if _text(row, "Host Disease") == "rectal screening" else ""):
        if site := next((site for pattern, site in _SITE_WORDS if text and pattern.search(text)), ""):
            return site
    if sample in _SITE:
        return None if sample == "milk" and (group != "Animal" or re.search(r"\bbulk\b|\btanks?\b|\bpowder\b", source)) else _SITE[sample]
    package = re.search(r"\.human-(gut|oral|skin|vaginal)\b", str(row.get("Submitted Package") or ""))
    return _PACKAGE_SITE[package[1]] if package and not source else None


# --- illness and health ---------------------------------------------------------------------------------------------------
_CARRIED = _rx(r"\b(?:asymptomatic\w*|coloni[sz]\w*|carriers?|carriage|screening|surveillance|healthy|controls?|commensals?|vaccin\w*|non[- ]?clinical|convalescent|versus|vs|outbreak|collection|environment\w*|contacts?|food|risk|potential|model|probiotic|mutants?|reference|study|cohort|participating|remission)\b")
_ABOUT_THIS_HOST = _rx(r"\b(?:isolat\w+|strains?|patients?|caus\w+|associated|from|with|due to|positive|clinical|sample)\b")
_INVASIVE = {"Streptococcus pyogenes": "invasive group A streptococcal disease", "Streptococcus pneumoniae": "invasive pneumococcal disease"}
_INVASIVE_WORDS = _rx(r"\bi-?gas(?:_|\b)|\bipd\b|\binvasive (?:\w+ ){0,3}(?:infections?|diseases?|isolates?)|_igas_")
_ABSCESS = _rx(r"\babs[cs]?es+\w*|\babces\w*")
_NAMED_ILLNESS = _rx(
    r"(?:itis|osis|a?emia|oma|omas|pathy|plegia|rrhagia)\b|\b(?:syndrome|disease|failure|infarct\w*|injur(?:y|ies)|cancers?|tumou?rs?|h(?:a)?emorrhage|fractures?|trauma|burns?|shock|stroke|contusions?|stenosis|perforation|obstruction|necrosis|infections?|contracture|lithiasis|stones?|"
    r"dehiscence|abortion|cholerae|furuncles?|boils?|dysentery|fever|nosocomial|foulbrood)\b|"
    + second_test_corrections.MORE_ILL_WORDS
)
_NOT_ILL = _rx(
    r"\b(?:no|non|not|without|negative|healthy|health|control|controls|asymptomatic|carri\w+|coloni[sz]\w*|screen\w*|surveillance|commensal|unknown|unspecified|vaccin\w*|suspect\w*|possible|recovered|previous|history|resistan\w*|producing|or|contact|exposed|bacteri(?:a|al|um)|gravidity|monitoring|general|pregnan\w*|transplant\w*)\b|^(?:disease|diseases|infection|infections)$"
)
_HEALTHY = _rx(r"\bhealthy (?:human |adult |\w+ )?(?:volunteers?|donors?|individuals?|people|persons?|humans?|adults?|child(?:ren)?|infants?|subjects?|wom[ae]n|m[ae]n|group|pigs?|cattle|cows?|chickens?|dogs?|feces)\b")
_SYMPTOMLESS = _rx(r"\basymptomatic (?:\w+ )?(?:carriers?|carriage|individuals?|persons?|people|child(?:ren)?|patients?|infants?|wom[ae]n)\b")
_CARRIAGE = _rx(r"\bcarriage isolates?\b|^(?:.* ; )?carriage$|\bnasal carriage\b|\bcolonization isolates?\b")


def _disease(row: Mapping[str, Any]) -> str:
    group, species = str(row.get("Source_Category_SD") or ""), " ".join(str(row.get("Organism Name") or "").split()[:2])
    present = str(row.get("Host_Disease_SD") or "")
    source, stated = _text(row, "Isolation Source"), _text(row, "Host Disease", "Host Health State")
    if group not in {"Human", "Animal"}:
        return ""
    if present == "infectious disease":
        return "wound infection" if str(row.get("Isolation_Site_SD") or "") == "wound" and re.search(r"\bwounds?\b|\bburns?\b", source) else ""
    if present or _CARRIED.search(f"{source} ; {stated}"):
        return ""
    if species == "Vibrio cholerae" and re.fullmatch(r"cholerae", stated):
        return "cholera"
    if re.fullmatch(r"(?:\w+ )?abortion", source):
        return "abortion/reproductive disorder"
    if re.fullmatch(r"infected lungs?", source):
        return "respiratory infection"
    if str(row.get("Sample_Type_SD") or "") == "blood" and re.search(r"\bbacter(?:a)?emia\b|\bbloodstream infection", about(row)):
        return "sepsis/bacteremia"
    if _ABSCESS.search(source) and not re.search(r"\bwounds?\b|/|\bor\b", source):
        named = [name for name in diseases_in(source) if name not in GENERIC]
        return named[0] if len(named) == 1 else "abscess"
    text = about(row)
    if not text or _CARRIED.search(text):
        return ""
    if species in _INVASIVE and _INVASIVE_WORDS.search(text) and not re.search(r"(?:\b|_)non[-_ ]?invasive|\band (?:non-?invasive|pharyn\w*|carriage)\b", text):
        return _INVASIVE[species]
    if group == "Human" and re.search(r"\buti (?:patients?|samples?|isolates?|strains?)\b", text):
        return "urinary tract infection"
    if re.search(r"^cf (?:positive|patient|isolate)$|\bcystic fibrosis (?:patients?|isolates?|sputum|lung)\b", text):
        return "cystic fibrosis" if group == "Human" else ""
    if not _ABOUT_THIS_HOST.search(text) or re.search(r"\band\b.*\binfections?\b.*\band\b", text):
        return ""
    named = [name for name in diseases_in(text) if name not in GENERIC and name != "diarrheal disease"]
    if len(named) != 1:
        return ""
    if named[0] == "cystic fibrosis" and "cystic fibrosis" not in text:
        return ""
    return "" if named[0] in {"bacteriuria", "foodborne illness", "healthcare-associated infection", "respiratory infection", "gastroenteritis", "tuberculosis", "Shiga toxin-producing Escherichia coli infection"} and not re.search(r"\bpatients?\b", text) else named[0]


def _health(row: Mapping[str, Any]) -> str:
    group, present = str(row.get("Source_Category_SD") or ""), str(row.get("Host_Health_State_SD") or "")
    if group not in {"Human", "Animal", "Plant"} or present:
        return ""
    stated = _text(row, "Host Disease")
    disease = str(row.get("Host_Disease_SD") or "")
    if disease and disease != "healthy/no disease reported" and str(row.get("Host_Disease_SD_Method") or "") == TITLE:
        return "diseased"
    if stated:
        return "diseased" if _NAMED_ILLNESS.search(stated) and not _NOT_ILL.search(stated) else ""
    text = about(row)
    if re.search(r"^(?:infected|diseased) (?:tissues?|organs?|lungs?|skin|pigs?|fish|birds?|animals?|chickens?|shrimps?)$", _text(row, "Isolation Source")) or re.search(r"\bdiseased (?:swine|pigs?|flocks?|birds?|fish|koi|carp|animals?|cattle|calves|chickens?|dogs?|cats?)\b", f"{text} ; {_text(row, 'Host', 'Environment Medium')}"):
        return "diseased"
    ill = re.search(r"\bpatients?\b(?! participating)|\bdiseased?\b|\binfect\w*", _SYMPTOMLESS.sub(" ", text))
    if str(row.get("Sample_Type_SD") or "") in {"blood", "cerebrospinal fluid", "pus/abscess material"}:
        return ""
    if _SYMPTOMLESS.search(text) and not ill:
        return "asymptomatic"
    if _HEALTHY.search(f"{text} ; {_text(row, 'Environment (Local Scale)')}") and not ill:
        return "healthy"
    return ""


_CLINICAL = _rx(rf"\bclinical (?:isolates?|strains?|samples?|specimens?)\b|\b(?:from|of) (?:an? |the )?(?:[\w-]+ ){{0,4}}patients?\b|\bpatient (?:samples?|isolates?|biops\w+)\b")
_FACILITY = _rx(r"\b(?:hospitals?|clinics?|medical cent(?:er|re)s?|health ?care|facilit(?:y|ies)|infirmary)\b")
_NOT_CLINICAL = _rx(r"\bfrom (?:the )?(?:\w+ )?environment\w*|\bnon-?clinical\b|\band (?:food|animal|environment\w*)\b|\bsurveillance\b|\bcoloni[sz]\w*|\bcarriage\b|\bcarriers?\b|\bhealthy\b|\bscreening\b|\bcontrols?\b|\bmetagenom\w*")


def _status(row: Mapping[str, Any]) -> str:
    """Clinical or not, when only the title or the description says it."""
    label = str(row.get("Isolation_Source_SD") or "")
    if not label and str(row.get("Source_Category_SD") or "") == "Human":
        text = f"{about(row)} ; {_text(row, 'Submitted Host Description')}"
        return HUMAN_CLINICAL if (_CLINICAL.search(text) or re.search(r"\bclinical blood samples?\b|(?:^|; )patients?$", text)) and not _NOT_CLINICAL.search(text) else ""
    if label != HUMAN_NOT_STATED:
        return ""
    if re.search(r"\b(?:staff|workers?|personnel)\b", _text(row, "Isolation Source")):
        return ""
    status = human_status({**row, "Isolation Source": _FACILITY.sub(" ", _text(row, "Isolation Source"))})
    if status != HUMAN_NOT_STATED:
        return status
    if str(row.get("Host_Health_State_SD") or "") in {"healthy", "asymptomatic"}:
        return HUMAN_NON_CLINICAL
    source = _text(row, "Isolation Source")
    if re.search(r"^screen$|\bsurveillance\b", source):
        return HUMAN_NON_CLINICAL
    text = about(row)
    if _CARRIAGE.search(text) and not re.search(r"\bpatients?\b|\binfect\w*|\bclinical\b", text):
        return HUMAN_NON_CLINICAL
    return HUMAN_CLINICAL if _CLINICAL.search(text) and not _NOT_CLINICAL.search(text) else ""


def complete(row: dict[str, Any], put: Any, *, broad: Any, group_of: Any, category_of: Mapping[str, str], known: Any = ()) -> None:
    """The last look at one record; `put` writes a label together with its method."""
    def write(column: str, label: str, method: str, broader: Any = broad) -> None:
        put(row, column, label, method if label else "missing")
        row[f"{column}_Broad"] = broader(label) if label else ""

    group, source = str(row.get("Source_Category_SD") or ""), _text(row, "Isolation Source")
    if sample := _specimen(row):
        write("Sample_Type_SD", sample, TITLE, group_of)
        if not group:
            row["Source_Category_SD"], row["Source_Category_SD_Method"] = "Host type not stated", TITLE
    rare_wordings.fill(row, write, group_of)
    sample = str(row.get("Sample_Type_SD") or "")
    if sample == "cerebrospinal fluid" and re.search(r"\brumen\b|\brumin\w*", _text(row, "Isolation Source", "Environment (Broad Scale)", "Environment (Local Scale)", "Environment Medium")):
        sample = "rumen content"  # rumen liquor
        write("Sample_Type_SD", sample, "sample_material", group_of)
        write("Isolation_Site_SD", "gastrointestinal tract", "sample_type")
    if _CARCASS_RINSE.search(source) and (not sample or sample.endswith("carcass") or sample in {"chicken meat", "poultry meat (type not stated)"}):
        write("Sample_Type_SD", "carcass swab/rinse", "sample_material", group_of)
    elif not sample and group in _SURFACE_GROUPS and _SURFACE.search(source):
        write("Sample_Type_SD", "environmental surface/swab", "sample_material", group_of)
    elif not sample and row.get("Isolation_Source_SD") == "marine/coastal environment" and _WATER_WORD.search(_text(row, "Environment (Broad Scale)")) and _OPEN_SEA.search(_text(row, "Environment (Local Scale)", "Environment Medium")) and not re.search(r"\bsediment\b|\bvent\b|\bcoral\b|\bsponge\b", _text(row, "Environment (Local Scale)", "Environment Medium", "Isolation Source")):
        write("Sample_Type_SD", "seawater", "sample_setting", group_of)
    label = str(row.get("Isolation_Source_SD") or "")
    places = _text(row, "Isolation Source", "Environment (Local Scale)", "Environment Medium", "Submitted Metagenome Source")
    better = ""
    if label == "soil/terrestrial environment" and _ICE.search(places) and not _NOT_ICE.search(places) or label == "marine/coastal environment" and re.search(r"\bnon[- ]?tidal fresh ?water\b", source):
        better = "freshwater/inland water"
    elif label in {"healthcare-associated environment", "healthcare facility"} and sample == "hospital wastewater":
        better = "wastewater/organic waste"
    if better:
        write("Isolation_Source_SD", better, "word_in_context")
        row["Source_Category_SD"], row["Source_Category_SD_Method"] = category_of.get(better, ""), "isolation_source"
    if (site := _site(row)) is not None and site != str(row.get("Isolation_Site_SD") or ""):
        write("Isolation_Site_SD", site, "sample_type")
    if disease := _disease(row):
        from_text = not (_ABSCESS.search(source) or str(row.get("Host_Disease_SD") or "") or disease == "cholera")
        write("Host_Disease_SD", disease, TITLE if from_text else "named_disease_review")
        if not str(row.get("Host_Health_State_SD") or ""):
            write("Host_Health_State_SD", "diseased", "named_illness")
    second_test_corrections.correct(row, write, group_of, category_of, known)
    if health := _health(row):
        write("Host_Health_State_SD", health, TITLE if health != "diseased" else "named_illness")
    if status := _status(row):
        write("Isolation_Source_SD", status, TITLE)
    screen_corrections.correct(row, write, group_of, category_of)
    second_test_corrections.agreed_choices(row, write)
