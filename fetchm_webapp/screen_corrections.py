"""Mistakes found when GPT-6.3 Astra labelled every frequent description of the database without seeing FetchM's labels.

Each difference was read; only real mistakes and labels that disagreed with FetchM's own usage are corrected here, never
a mere difference of definition (docs/FULL_SCREEN.md).
"""

from __future__ import annotations

import re
from typing import Any, Callable, Mapping

import last_reading
import screen_gaps
from source_category import _text
from submitted_record import is_missing

METHOD = "full_screen"
_rx = lambda pattern: re.compile(pattern, re.I)
_BROAD, _LOCAL, _MEDIUM, _META = "Environment (Broad Scale)", "Environment (Local Scale)", "Environment Medium", "Submitted Metagenome Source"

# --- hosts --------------------------------------------------------------------------------------------------------------
_FOOD_ANIMALS = tuple((_rx(pattern), name) for pattern, name in (
    (r"^(?:raw |fresh |frozen |marine |shucked |live |whole )*oysters?$", "Ostreidae"), (r"^(?:raw |fresh |frozen |cooked |sea |marine |live |whole )*shrimps?$|^shrimp \(sh\)$", "Decapoda"), (r"^(?:cold |hot )?smoked salmon(?: fillets?)?$", "Salmonidae"),
    (r"^(?:fresh |raw )*enoki mushrooms?$", "Flammulina filiformis"), (r"^product[- ]raw[- ]intact[- ]siluriformes\W*ictaluridae\b.*", "Ictaluridae"), (r"^product[- ]raw[- ]intact[- ]siluriformes$", "Siluriformes"),
    (r"^mariane macroalgea grateloupia\b.*", "Grateloupia"), (r"^mariane macroalgea gelidium\b.*", "Gelidium"), (r"^calve,? f(?:a)?eces$|^calve$", "Bos taurus"),
))
_CROPS = {"tomato": "Solanum lycopersicum", "maize": "Zea mays", "corn": "Zea mays", "wheat": "Triticum aestivum", "rice": "Oryza sativa", "soybean": "Glycine max", "barley": "Hordeum vulgare", "potato": "Solanum tuberosum", "rice root": "Oryza sativa", "maize root": "Zea mays", "wheat root": "Triticum aestivum"}
_NAMED_METAGENOME = {"crustacean metagenome": "Crustacea", "annelid metagenome": "Annelida", "mollusc metagenome": "Mollusca"}
_DIGESTIVE = {"zebrafish": "Danio rerio", "rainbow trout": "Oncorhynchus mykiss"}


def screened_host(row: Mapping[str, Any], present: str) -> str:
    """The host that the words name although the label is empty, too broad or another species."""
    return last_reading.read_host(row, present) or _screened_host(row, present) or screen_gaps.named_host(row, present)


def _screened_host(row: Mapping[str, Any], present: str) -> str:
    host, source, medium, broad = _text(row, "Host"), _text(row, "Isolation Source"), _text(row, _MEDIUM), _text(row, _BROAD)
    if present == "Gallus" and host == "gallus" or present == "Aves" and host == "poultry" and (source == "chicken" or _text(row, _LOCAL) == "gallus gallus"):
        return "Gallus gallus"
    if present == "Canis lupus" and re.search(r"\bcanis lupus famil\w+", f"{host} {source}"):
        return "Canis lupus familiaris"
    if not is_missing(row.get("Host")):
        return ""
    if present == "Viridiplantae" and re.fullmatch(r"carrot plants?", source):
        return "Daucus carota"
    if present in {"", "Actinopterygii"} and (match := re.fullmatch(r"(zebrafish|rainbow trout) digestive system", broad)):
        return _DIGESTIVE[match[1]]
    if present:
        return ""
    if is_missing(row.get(_META)) and (name := next((name for pattern, name in _FOOD_ANIMALS if pattern.search(source)), "")) or (name := next((name for pattern, name in _FOOD_ANIMALS if source.startswith("mariane") and pattern.search(source)), "")):
        return name
    product = f"{_text(row, 'Submitted Food Product')} {_text(row, _MEDIUM)}"
    if re.search(r"\bmilk\b", f"{source} {product}") and re.search(r"\bbovine\b|\bcows?\b", product):
        return "Bos taurus"
    if _text(row, _META) in _NAMED_METAGENOME and re.fullmatch(r"(?:\w+ metagenome)?", broad):
        return _NAMED_METAGENOME[_text(row, _META)]
    if medium in _CROPS and re.search(r"\brhizosphere\b|\broot\b", f"{source} {_text(row, _LOCAL)} {medium}"):
        return _CROPS[medium]
    return ""


# NCBI numbers of the names that the host dictionary does not hold.
HOST_TAXIDS = {**screen_gaps.HOST_TAXIDS, **last_reading.HOST_TAXIDS, "Siluriformes": "7995", "Ictaluridae": "7996", "Decapoda": "6683", "Crustacea": "197562", "Gelidium": "2811", "Grateloupia": "31454"}
_NO_HOST = _rx(r"^bovine farms?$|\bhog fuel\b|^floor from (?:pork|beef|chicken|meat) processing\b")


def screened_no_host(row: Mapping[str, Any]) -> bool:
    return is_missing(row.get("Host")) and bool(_NO_HOST.search(_text(row, "Isolation Source")))


# --- illnesses ------------------------------------------------------------------------------------------------------------
_CANCER = ((_rx(r"\bcolorectal (?:cancer|tumou?rs?|carcinoma)\b"), "colorectal neoplasm"), (_rx(r"\b(?:nasopharyngeal|squamous cell|hepatocellular|oral|lung) carcinomas?\b"), "neoplasm/cancer"))
_GERM_NAMED = (  # as for salmonellosis: the germ named in the illness names the illness
    (_rx(r"\bshigell\w*\b"), "Shigella", "shigellosis"), (_rx(r"\bcampylobacter\w*\b"), "Campylobacter", "campylobacteriosis"), (_rx(r"\bstec\b|\bshiga\b|\behec\b"), "Escherichia", "Shiga toxin-producing Escherichia coli infection"),
)
_GUT = {"gastroenteritis", "enteritis", "diarrheal disease", "foodborne illness"}


def _illness(row: Mapping[str, Any]) -> str:
    present, stated, source, organism = str(row.get("Host_Disease_SD") or ""), _text(row, "Host Disease"), _text(row, "Isolation Source"), str(row.get("Organism Name") or "")
    if present in _GUT and not re.search(r"\bnon\b|\bnot\b|\bcarrier\b|\bor\b", stated):
        for pattern, genus, label in _GERM_NAMED:
            if organism.startswith(genus) and pattern.search(stated):
                return label
    if present == "urinary tract infection" and re.search(r"\bbacter(?:a)?emia with (?:other source than )?(?:an? )?urinary tract infection\b", stated):
        return "sepsis/bacteremia"
    if present == "infectious disease" and source == "urinary tract" and stated == "clinical infection":
        return "urinary tract infection"
    if present or re.search(r"\b(?:control|healthy|adjacent|normal|free|without|non)\b", f"{source} {_text(row, 'Host Health State')}"):
        return ""
    people = str(row.get("Source_Category_SD") or "") == "Human"
    if people and not re.search(r"\bcell lines?\b|\bdistant\b", source):
        if label := next((label for pattern, label in _CANCER if pattern.search(source)), ""):
            return label
    if people and organism.startswith("Neisseria meningitidis") and source == "invasive":
        return "meningococcal disease"
    if organism.startswith("Streptococcus agalactiae") and re.search(r"\b(?:early|late) onset disease\b", _text(row, "Sample Type", "Host Disease")):
        return "group B streptococcal infection"
    if stated == "itu" and str(row.get("Sample_Type_SD") or "") == "urine":
        return "urinary tract infection"
    if re.fullmatch(r"bacter(?:a)?emia", _text(row, "Sample Type")) or re.fullmatch(r"no source bacteri?emia", source) or _text(row, _LOCAL) == "sepsis":
        return "sepsis/bacteremia"
    for pattern, label in (
        (r"\bstreptococcus suis[- ]associated disease\b", "streptococcosis"),
    ):
        if re.search(pattern, stated):
            return label
    if stated == "respiratory" and str(row.get("Source_Category_SD") or "") == "Animal":
        return "respiratory disease"
    for pattern, label in (
        (r"^abscess ?/ ?pus$", "abscess"), (r"^infected wounds?$", "wound infection"), (r"\(gastroenteritis\)", "gastroenteritis"), (r"^broilers? with colibacillosis\b", "colibacillosis"), (r"^digital dermatitis lesions?$", "dermatitis"),
    ):
        if re.search(pattern, source):
            return label
    local = _text(row, _LOCAL)
    if match := re.search(r"\bpatient with (?:with )?(?:chronic )?periodontitis\b|^ankylosing spondylitis patient$", local):
        return "periodontal disease" if "periodontitis" in match[0] else "ankylosing spondylitis"
    return ""


# --- samples ----------------------------------------------------------------------------------------------------------------
_BOTH_SITES = _rx(r"\brecto[- ]?vaginal\b|\bvagin\w*[ -]*(?:/|-|and|&)[ -]*rect\w*|\brect\w*[ -]*(?:/|-|and|&)[ -]*vagin\w*|\bnasal[- ]?peri ?rectal\b|\bcloacal or tracheal\b")
_SEVERAL = "swab (several body sites)"


def _sample(row: Mapping[str, Any]) -> str | None:
    present, group = str(row.get("Sample_Type_SD") or ""), str(row.get("Source_Category_SD") or "")
    source, broad, local, medium, meta = (_text(row, name) for name in ("Isolation Source", _BROAD, _LOCAL, _MEDIUM, _META))
    ifsac, tissue, stated = _text(row, "Submitted IFSAC Category"), _text(row, "Isolation Site"), _text(row, "Host Disease")
    if _BOTH_SITES.search(source) and present in {"vaginal specimen", "vaginal swab", "rectal/perianal specimen", "rectal/perianal swab", "nasal swab", "nasal specimen", "cloacal swab", "cloacal specimen"}:
        return _SEVERAL
    if present == "rectal/perianal swab" and re.fullmatch(r"(?:rectal swabs? or (?:f(?:a)?eces|stool)|(?:f(?:a)?eces|stool) or rectal swabs?)", source):
        return "gut sample (material not stated)"
    if present == "rectal/perianal specimen" and (re.search(r"\brectal swabs?$", source) or _text(row, "Sample Type") == "swab" and tissue == "rectum"):
        return "rectal/perianal swab"
    if present == "sediment":
        if broad == "freshwater" and local == "standing freshwater":
            return "lake/pond sediment"
        if broad == "freshwater" and local == "running freshwater":
            return "river/stream sediment"
        if broad == "saltwater" and local != "saline lakes" or re.search(r"\b(?:urban|natural) saltwater\b", source):
            return "marine sediment"
        if re.search(r"\bhot springs? metagenome\b", meta):
            return "hot spring sediment"
    if present == "marine sediment" and (re.search(r"\bdeep[- ]sea\b|\bhadal\b|\bcold seep\b|\babyssal\b", f"{broad} {local}") or re.search(r"\b(?:methane|cold) seep\b", source)):
        return "cold seep/deep-sea sediment"
    if present == "soil":
        if broad == "fields" or re.search(r"\bfet?r?tili[sz]ed topsoil\b|\bfetilized topsoil\b", source):
            return "agricultural soil"
        if broad == "forests" or re.fullmatch(r"(?:deciduous|coniferous|mixed) forest", broad):
            return "forest soil"
        if re.search(r"\bdesert biome\b", broad) and group == "Natural environment":
            return "desert soil/sand"
    if present in {"water", "wastewater"} and (re.search(r"\bmine drainage metagenome\b", meta) and (source == "water" or re.search(r"\bmine wastewater\b", source))):
        return "mine drainage"
    if present == "biopsy/tissue" and group == "Plant":
        return "plant tissue"
    if present == "biopsy/tissue" and re.fullmatch(r"wound ?/ ?tissue ?/ ?ulcer", source):
        return "wound/lesion specimen"
    if present == "clinical specimen (type not stated)" and source == "ssti":
        return "skin specimen"
    if present:
        return None
    body = group in {"Human", "Animal"}
    if body and _text(row, "Submitted Animal Environment") == "feces" and re.fullmatch(r"(?:human|canine|feline|avian|bovine|porcine|equine|ovine|caprine|animal|dog|cat|bird|chicken|pig|cow|cattle)?", source):
        return "feces/stool"
    if body and (re.search(r"\bskin and to?ft tissue infection\b|\b(?:popliteal|antecubital)[- ]fossa\b", source) or broad == "human skin"):
        return "skin specimen"
    if group == "Human" and (stated == "rectal screening" or re.fullmatch(r"peri ?rectal", tissue)):
        return "rectal/perianal specimen"
    if group == "Human" and re.fullmatch(r"phar?[yi]?[gn]+[ye]?[gn]?[ry]*[ea]*l|pharyngeal", tissue):
        return "throat/oropharyngeal specimen"
    if group == "Human" and source == "cxwnd":
        return "wound/lesion specimen"
    if source == "environment" and str(row.get("Isolation_Source_SD") or "") == "environmental material":
        return "environmental material (type not stated)"
    if re.search(r"\brifle well\b", source):
        return "groundwater"
    if group in {"Plant", "Plant or plant food (not stated)"}:
        if match := re.fullmatch(r"(?:\w+ )?(leaf|root)(?: \[.*)?", medium) or re.fullmatch(r"(leaf|root)", broad):
            return "plant leaf" if match[1] == "leaf" else "plant root"
        if re.fullmatch(r"vegetables?", source):
            return "vegetable (type not stated)"
    if "environmental-water" in ifsac or re.fullmatch(r"canals?", source):
        if re.fullmatch(r"(?:rivers?|creeks?|streams?|canals?)", source):
            return "river/stream water"
    if meta == "glacier metagenome" and source in {"", meta}:
        return "ice/snow"
    if meta == "oil metagenome" and source in {"", meta}:
        return "crude oil/hydrocarbon"
    if broad == "wastewater" and re.fullmatch(r"(?:metagenome)?", source) or re.fullmatch(r"m?wwtps? (?:inflow|outlet|inlet|outflow|influent|effluent)", source):
        return "wastewater"
    if re.fullmatch(r"bath ?water", source):
        return "water"
    if (medium == "fjord" and "marine" in local) or (source == "ocean" and medium == "aqueous"):
        return "seawater"
    return None


# --- the setting --------------------------------------------------------------------------------------------------------------
def _setting(row: Mapping[str, Any]) -> str:
    label, sample = str(row.get("Isolation_Source_SD") or ""), str(row.get("Sample_Type_SD") or "")
    source, broad, local, medium = (_text(row, name) for name in ("Isolation Source", _BROAD, _LOCAL, _MEDIUM))
    if row.get("Host_SD") in set(_NAMED_METAGENOME.values()) and _text(row, _META) in _NAMED_METAGENOME and label != "animal-associated material" and is_missing(row.get("Host")):
        return "animal-associated material"
    if label == "sediment (setting not stated)" and sample in {"marine sediment", "cold seep/deep-sea sediment"} and "saltwater" in f"{broad} {local} {source}":
        return "marine/coastal environment"
    if label == "freshwater/inland water" and re.fullmatch(r"(?:\w+ )?spring rolls?", source):
        return "food/food product"
    if label == "water (type not stated)" and re.fullmatch(r"canals?", source):
        return "freshwater/inland water"
    if label == "groundwater/subsurface" and re.search(r"\bhot ?springs?\b", f"{source} {broad} {local}") or label == "soil/terrestrial environment" and re.search(r"\bstromatolite\b", f"{source} {local}") or label == "soil/terrestrial environment" and "geothermally active" in f"{broad} {local}":
        return "geothermal/geologic environment"
    if label == "marine/coastal environment" and re.fullmatch(r"marine macroalgae", medium) and not source:
        return "alga/fungus/protist-associated material"
    if label == "poultry meat/product" and (re.search(r"\bground turkey\b", f"{source} {_text(row, 'Host')}") or re.search(r"^animal-turkey-", source)):
        return "turkey meat/product"
    if label in {"", "environmental material"} and broad == "engineered" and re.fullmatch(r"(?:engineered|metagenome|biofilm biome)", local):
        return "bioreactor/engineered system"
    if label == "environmental material" and re.fullmatch(r"room env|in-house environment", source):
        return "built environment"
    if label == "human material (clinical status not stated)" and re.search(r"\bcarr?a?ira?ge\b|\bcarraige\b", _text(row, "Host Health State", "Host Disease")):
        return "human non-clinical material"
    if label == "human material (clinical status not stated)" and _text(row, "Host Disease") == "surveillance":
        return "human non-clinical material"
    if not label and str(row.get("Host_SD") or "") == "Homo sapiens" and sample == "gastric tissue/biopsy":
        return "human clinical material"
    return ""


_HANDS = _rx(r"^(?:hcw hands?|participant hands?\b.*)$")
_SITE_LOWER, _SITE_UPPER, _SITE_ANY = "lower respiratory tract/bronch/pleural cavity", "nasal cavity/sinus/upper respiratory tract", "respiratory tract"


def _site(row: Mapping[str, Any]) -> str | None:
    present, source, sample = (str(row.get("Isolation_Site_SD") or ""), _text(row, "Isolation Source"), str(row.get("Sample_Type_SD") or ""))
    if sample == _SEVERAL:
        return "" if present and _BOTH_SITES.search(source) else None
    if present == _SITE_ANY and re.search(r"\blower respiratory tract\b", source):
        return _SITE_LOWER
    if present == _SITE_ANY and re.fullmatch(r"upper respiratory tract", source):
        return _SITE_UPPER
    if re.fullmatch(r"oropharynx, sputum,? or bronchoalveolar lavage|sputum or oropharyngeal", source):
        return _SITE_ANY
    if present == "gastrointestinal tract" and sample in {"cloacal swab", "cloacal specimen"}:
        return "cloaca"
    if present:
        return None
    if re.fullmatch(r"urinogenital fluid", source):
        return "urogenital tract"
    return {"plant root": "plant root/rhizosphere", "plant leaf": "leaf tissue"}.get(sample) if re.search(r"\b(?:leaf|root)\b", _text(row, _MEDIUM, _BROAD)) else {
        "rectal/perianal specimen": "rectum/perianal region", "feces/stool": "gastrointestinal tract", "skin specimen": "skin/body surface", "wound/lesion specimen": "wound", "throat/oropharyngeal specimen": "nasopharynx/oropharynx",
    }.get(sample) if str(row.get("Sample_Type_SD_Method") or "") == METHOD else None


def correct(row: dict[str, Any], write: Callable[..., None], group_of: Callable[[str], str], category_of: Mapping[str, str]) -> None:
    if _HANDS.search(_text(row, "Isolation Source")) and str(row.get("Source_Category_SD") or "") == "Healthcare environment":
        write("Isolation_Source_SD", "human material (clinical status not stated)", METHOD)
        row["Source_Category_SD"], row["Source_Category_SD_Method"] = "Human", METHOD
        write("Sample_Type_SD", "skin specimen", METHOD, group_of)
        write("Isolation_Site_SD", "skin/body surface", METHOD)
    if (sample := _sample(row)) is not None:
        write("Sample_Type_SD", sample, METHOD, group_of)
    if setting := _setting(row):
        write("Isolation_Source_SD", setting, METHOD)
        row["Source_Category_SD"], row["Source_Category_SD_Method"] = category_of.get(setting, "") or str(row.get("Source_Category_SD") or ""), "isolation_source"
    if (site := _site(row)) is not None:
        write("Isolation_Site_SD", site, METHOD if site else "missing")
    if disease := _illness(row):
        write("Host_Disease_SD", disease, METHOD)
        if not str(row.get("Host_Health_State_SD") or ""):
            write("Host_Health_State_SD", "diseased", "named_illness")
    if not str(row.get("Host_Health_State_SD") or "") and re.match(r"healthy \w+$", _text(row, "Host")) and not str(row.get("Host_Disease_SD") or ""):
        write("Host_Health_State_SD", "healthy", METHOD)
    screen_gaps.correct(row, write, group_of, category_of)
    last_reading.correct(row, write, group_of, screen_gaps._SITES)
