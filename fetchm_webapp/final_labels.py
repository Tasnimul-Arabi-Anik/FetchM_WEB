"""The last step of labelling: what was sampled, the environmental material, the kind of genome, tidy names and ontology IDs.

It reads only the submitted fields and the labels made before it, so running it twice changes nothing.
"""

from __future__ import annotations

import csv
import re
from functools import lru_cache
from pathlib import Path
from typing import Any, Mapping

import reviewed_labels
import stated_elsewhere
from everyday_words import FEED_MEAL, METHOD as IN_CONTEXT, MIXED_DISH, SEAFOOD_NAME, corrected_label
from food_material import FOOD_LABELS, MEAT_LABELS, food_material
from sample_material import ALL_MATERIALS, ENVIRONMENT, FOOD, GENERIC, HOST, MATERIAL_KIND, first_material, material, words
from source_category import BROAD_BY_LABEL, CATEGORY_BY_LABEL
from submitted_evidence import is_laboratory_form
from submitted_record import is_missing

HOST_GROUPS = {"Human", "Animal", "Host type not stated"}
CARCASS = "carcass swab/rinse"
_MEATS = set(MEAT_LABELS) | {"fish", "edible offal"}
UNSTATED = "environmental material (type not stated)"
_GENERAL_MEAT = {"meat (type not stated)", "poultry meat (type not stated)"}
_MEAT_OF_HOST = {"Gallus": "chicken meat", "Meleagris": "turkey meat", "Bos": "beef", "Sus": "pork", "Ovis": "lamb/goat meat", "Capra": "lamb/goat meat", "Anas": "duck/goose meat", "Anser": "duck/goose meat"}
_SAMPLE_FIELDS = (
    "Sample Type", "Isolation Source", "Isolation Site", "Environment Medium", "Environment (Local Scale)", "Submitted Metagenome Source", "Submitted Host Description",
    "Submitted Food Product", "Submitted Ontology Term",
)
_FOOD_FIELDS = ("Isolation Source", "Submitted Food Product", "Submitted Ontology Term", "Sample Type", "Submitted Host Description", "Submitted IFSAC Category", "Environment Medium")
_SETTINGS = ("Environment Medium", "Isolation Source", "Environment (Local Scale)", "Environment (Broad Scale)")

# Earlier labels that stay true under a clearer or shared name. Places and laboratory forms are left out on purpose.
KEPT_SAMPLE = {
    "feces/stool": "feces/stool", "gut content": "gut content", "food": "food (type not stated)", "food product": "food (type not stated)", "clinical sample": "clinical specimen (type not stated)",
    "clinical material": "clinical specimen (type not stated)", "patient/clinical": "clinical specimen (type not stated)", "tissue": "biopsy/tissue", "biopsy": "biopsy/tissue", "FFPE tissue": "biopsy/tissue",
    "respiratory sample": "respiratory specimen", "sterile body site": "sterile site specimen", "bodily fluid": "body fluid/aspirate (not specified)", "aspirate": "body fluid/aspirate (not specified)",
    "secretion": "body fluid/aspirate (not specified)", "swab": "swab (site not stated)", "surveillance swab": "swab (site not stated)", "clinical swab": "swab (site not stated)", "transport swab": "swab (site not stated)",
    "internal-site swab": "swab (site not stated)", "environmental swab": "environmental surface/swab", "food/animal-production swab": "environmental surface/swab", "bootsock/environmental swab": "environmental surface/swab",
    "meat": "meat (type not stated)", "poultry meat": "poultry meat (type not stated)", "seafood": "seafood (type not stated)", "ready-to-eat product": "ready-to-eat/mixed food", "ready-to-eat food": "ready-to-eat/mixed food",
    "bloodstream": "blood", "blood-derived material": "blood", "ascites": "peritoneal/ascitic fluid", "catheter": "medical device/catheter", "vegetable": "vegetable (type not stated)", "dairy food": "dairy product (type not stated)",
    "wood": "wood", "plant material": "plant tissue", "environmental sample": UNSTATED,
}
KEPT_MEDIUM = {
    "marine": "marine material (type not stated)", "environmental sample": UNSTATED, "environmental material": UNSTATED, "freshwater": "fresh water", "water": "water", "environmental water": "water", "saline water": "saline water",
    "biological waste material": "biological waste material", "biological product": "biological product", "culture medium": "culture medium", "agricultural organic material": "organic material", "natural/free-living": "",
}
MERGED = {
    "Environment_Broad_Scale_SD": {
        "host-associated gut environment": "host-associated gut/oral/fecal environment", "clinical/host-associated material": "host-associated environment", "built/urban environment": "built environment",
        "air/built environment": "built environment", "geothermal environment": "geologic/extreme environment", "anthropogenic terrestrial biome": "anthropogenic environment",
        "environmental sample": "environment (type not stated)",
    },
    "Environment_Local_Scale_SD": {
        "gut/fecal local context": "digestive tract/feces", "rumen/gut content": "digestive tract/feces", "agricultural environment": "agricultural land", "agricultural ecosystem": "agricultural land", "agricultural feature": "agricultural land",
        "healthcare facility surface": "healthcare facility", "built environment surface": "environmental surface", "cleanroom floor": "cleanroom", "mariculture biome": "aquaculture facility",
    },
    "Isolation_Site_SD": {
        "root": "plant root/rhizosphere", "skin": "skin/body surface", "cubital fossa": "skin/body surface", "ear": "ear", "bronchoalveolar lavage fluid": "lower respiratory tract/bronch/pleural cavity",
        "gastric biopsy": "stomach", "liver": "organ/tissue site", "kidney": "organ/tissue site", "gut content": "gastrointestinal tract", "tonsil/oropharyngeal site": "nasopharynx/oropharynx",
        "vagina": "urogenital tract", "cervix": "urogenital tract", "uterus": "urogenital tract",
    },
    "Host_Health_State_SD": {"healthy/no disease reported": "healthy"},
}
# Places that had been written as a sample type or a medium; they belong in the local setting.
PLACES = {
    "farm": "farm", "stream": "stream", "cold seep": "cold seep", "laboratory": "laboratory", "drain": "drain", "sink": "sink", "glacier": "glacier", "dairy farm": "dairy farm", "estuary": "estuary",
    "long-term care facility": "long-term care facility", "food processing environment": "food processing facility", "anaerobic digester": "anaerobic digester", "healthcare facility": "healthcare facility",
}
SPECIFIC_WATER = {label for label in ALL_MATERIALS if re.search(r"water$|brine|fluid$", label) and MATERIAL_KIND.get(label) == ENVIRONMENT} - {"water", "saline water", "fresh water", "surface water"}
SPECIFIC_SEDIMENT = {label for label in ALL_MATERIALS if label.endswith("sediment")} - {"sediment"}


def _value(row: Mapping[str, Any], column: str) -> str:
    value = row.get(column)
    return "" if is_missing(value) else words(value)


def _refine(label: str, row: Mapping[str, Any]) -> str:
    """"Water" from a reservoir is reservoir water; "sediment" from a mangrove is coastal sediment."""
    wanted, word = (SPECIFIC_WATER, "water") if label in {"water", "fresh water", "surface water"} else (SPECIFIC_SEDIMENT, "sediment") if label == "sediment" else ((), "")
    for column in _SETTINGS if wanted else ():
        text = _value(row, column)
        if text and len(text) < 200:
            found = material(f"{text} {word}")[0]
            if found in wanted:
                return found
    return label


_SPECIMEN_LIST = re.compile(r"\b(?:sputum|bile|blood|urine|pus|csf|stool|wound|lavage|swab)\b")


_CSF = r"(?:csf|cerebrospinal fluid)"
_BLOOD_AND_CSF = re.compile(rf"(?:human )?(?:blood(?: culture)?\W*(?:(?:or|and) )?{_CSF}|{_CSF}\W*(?:(?:or|and) )?blood(?: culture)?)")
_AIRWAY = re.compile(r"\b(?:sputum|oropharynx|throat swabs?|deep throat|bronchoalveolar lavage|bal|balf|endotracheal|tracheal)\b")


def _one_of_several(source: str) -> str:
    """"Blood or CSF" does not say which of the two this genome came from."""
    if _BLOOD_AND_CSF.fullmatch(source):
        return "sterile site specimen"
    airway = len(set(_AIRWAY.findall(source)))
    if (airway >= 2 and " or " in f" {source} " or airway >= 3) and not re.search(r"\b(?:blood|bile|urine|stool|wound)\b", source):
        return "respiratory specimen"
    if re.search(r"\bf(?:a)?eces\b.*\bor\b.*\b(?:gingival|tissue|blood)\b", source):
        return "clinical specimen (type not stated)"
    return ""


_NOT_A_PLANT_PART = re.compile(
    r"\bthorax\b|\btarsal\b|^annelid\b|^nematode community$|\broot knot nematode\b|\bo?esophageal bulbs?\b|\bbark beetle\b|\bgrass grub\b|\bstem borer\b|\b(?:oyster|geoduck|clam) seed\b|^kernels$|\bseedling collecting plate\b|\bcanker of apostichopus\b")
_SPICE = re.compile(r"\bmasala\b|\bspice (?:mix|mixture|rub)\b|\bspice mix for\b")
_MEAT_WITH_SPICE = re.compile(r"\b(?:sausage|steak|cooked|processed|ground|packaged|pickle)\b")


def _part_of_a_person(row: Mapping[str, Any], source: str) -> str:
    """"Gall", "trunk" and "stem explant" of a patient are no parts of a plant."""
    if re.fullmatch(r"gall(?: puncture)?", source):
        return "bile"
    if re.search(r"\bwound\b|\bburn", source):
        return "wound/lesion specimen"
    if "aorta" in source:
        return "biopsy/tissue"
    if not source and _value(row, "Isolation Site") == "trunk":
        return "skin specimen"
    return "gut content" if not source and "gut" in _value(row, "Submitted Metagenome Source") else ""


def sample_type(row: Mapping[str, Any]) -> tuple[str, str]:
    label, method = _sample_type(row)
    source = _value(row, "Isolation Source")
    category = row.get("Source_Category_SD")
    if label.startswith("plant ") and category == "Human":
        part = _part_of_a_person(row, source)
        return part, "sample_material" if part else "missing"
    if label.startswith("plant ") and category == "Animal" and _NOT_A_PLANT_PART.search(source):
        return "", "missing"
    if label == "microbial mat" and re.search(r"\bfloor mat\b|^swab/mat$|\bdrain under\b", source):
        return "environmental surface/swab", "sample_material"
    if label == "pus/abscess material" and "stromatolite" in source:
        return "microbial mat", "sample_material"
    if label == "blood" and "bioreactor" in source:
        return "bioreactor content", "sample_material"
    if label == "sponge tissue" and (row.get("Host_Phylum") == "Chordata" or re.search(r"\bsponge (?:walk ?in cooler|location not available)\b", source)):
        return "environmental surface/swab", "sample_material"  # A sampling sponge.
    if label in {"eye specimen", "saliva"} and re.search(r"\beye ?shadow\b|\beye drops?\b|\bchlorhexidine\b", source):
        return "", "missing"
    if label == "gut content" and category not in HOST_GROUPS and re.search(r"\bcrops?\b", source) and not re.search(r"\bguts?\b|\bintestin", source):
        return ("animal feed", "food_commodity") if "feed" in source.split() else ("", "missing")
    if label == "poultry litter/bedding" and category == "Natural environment" and re.search(r"\bdark earths? litter\b|^soil, litter$", source):
        return "plant litter", "sample_material"
    if label == "plant stem" and re.search(r"\bbranch of\b.*\briver\b", source):
        return "river/stream water", "sample_material"
    if category == "Food" and _SPICE.search(source) and not _MEAT_WITH_SPICE.search(source):
        return "spice/seasoning", "food_commodity"
    if row.get("Source_Category_SD") in HOST_GROUPS:
        if several := _one_of_several(source):
            return several, "sample_material"
        if re.search(r"\bfloor of (?:the )?mouth\b", source):
            return "oral specimen", "sample_material"
        if label == "environmental surface/swab" and "pelvic floor" in source:
            return "", "missing"
    if label == "coral tissue" and row.get("Isolation_Source_SD") == "marine/coastal environment":
        if re.search(r"\bmarine shallow water sand\b|\bsandy sediment\b", source):
            return "marine sediment", "sample_material"
        if "aquarium" in source:
            return ("plastic/microplastic" if "microplastic" in source else "aquaculture/pond water" if source.startswith("non filtered water") or "water from the water column" in source else ""), "sample_material"
    if row.get("Isolation_Source_SD") == "animal feed" and FEED_MEAL.search(source):
        return "pet food/treat" if re.search(r"\b(?:dogs?|cats?|pets?) food\b|\bkibble\b", source) else "animal feed", "food_commodity"
    if row.get("Source_Category_SD") == "Food":
        if MIXED_DISH.search(source) or (label == "leafy greens (other)" and re.search(r"\bsalad\b", source) and ("chicken" in source or SEAFOOD_NAME.search(source))):
            return "ready-to-eat/mixed food", "food_commodity"
        if label == "fermented vegetable/kimchi" and SEAFOOD_NAME.search(source) and "kimchi" not in source:
            return "smoked fish/fish product", "food_commodity"
    if label == "plant tissue" and source.startswith("olavius"):
        return "", "missing"
    if label in {"seawater", "water"} and re.fullmatch(r"(?:coastal|marine) sediments?", source):
        return "marine sediment", "sample_material"
    if label == "milk" and "plastic" in source.split():
        return "plastic/microplastic" if "microplastic" in source else "environmental surface/swab", "sample_material"
    if row.get("Source_Category_SD") in HOST_GROUPS and source.count(",") >= 2 and len(set(_SPECIMEN_LIST.findall(source))) >= 3:
        # A list of everything a study collected does not say which one this was.
        return "clinical specimen (type not stated)", "sample_material"
    if row.get("Isolation_Source_SD") == "animal feed" and label in {"", "biopsy/tissue", "ear specimen", "muscle tissue", "bone tissue", "plant tissue", "plant litter"}:
        fed = next((food for column in _FOOD_FIELDS if (food := food_material(_value(row, column))) in {"pet food/treat", "animal feed"}), "")
        return (fed, "food_commodity") if fed else (label, method)
    settings = " ; ".join(_value(row, column) for column in _SETTINGS)
    if label in {"soil", "sediment"} and re.search(r"\bmangroves?\b[\w ]*\bsediments?\b", settings):
        return "coastal/tidal sediment", "sample_setting"
    if label == "soil" and re.fullmatch(r"(?:[\w-]+ ){0,2}(?:forests?|woodlands?|rainforests?)(?: biome| ecosystem)?(?: envo \d+)?", _value(row, "Environment (Local Scale)")):
        return "forest soil", "sample_setting"
    if label in {"sludge", "wastewater"} and re.fullmatch(r"activated sludge(?: tank| system| process| basin| plant)?", _value(row, "Environment (Local Scale)")):
        return "activated sludge", "sample_setting"
    if label == "water" and row.get("Isolation_Source_SD") == "marine/coastal environment" and not re.search(r"\b(?:estuar\w*|brackish|lagoons?|sediments?|ice|vents?|ballast)\b", settings):
        return "seawater", "sample_setting"
    return label, method


def _sample_type(row: Mapping[str, Any]) -> tuple[str, str]:
    category = str(row.get("Source_Category_SD") or "")
    texts = [(column, _value(row, column)) for column in _SAMPLE_FIELDS]
    texts = [(column, text) for column, text in texts if text]
    if category == "Food":
        if any(material(text)[0] == CARCASS for _, text in texts):
            return CARCASS, "sample_material"
        general = ""
        for column in _FOOD_FIELDS:
            text = _value(row, column)
            label = food_material(text) if text else ""
            if not label and text and material(text)[0] in {"milk", "carcass"}:
                label = material(text)[0]
            if label and "not stated" not in label:
                return label, "food_commodity"
            general = general or label
        if general:
            # "Raw meat" from a chicken is chicken meat, and an earlier rule may have found the carcass.
            earlier = str(row.get("Sample_Type_SD") or "")
            if general in _GENERAL_MEAT:
                named = earlier if earlier in FOOD_LABELS and "carcass" in earlier else _MEAT_OF_HOST.get(str(row.get("Host_Genus") or str(row.get("Host_SD") or "").split(" ")[0]), "")
                return named or general, "food_commodity"
            return general, "food_commodity"
        meat = _MEAT_OF_HOST.get(str(row.get("Host_Genus") or ""), "")
        if meat and str(row.get("Isolation_Source_SD") or "").endswith("meat/product") and re.search(r"\b(?:thighs?|drumsticks?|breasts?|wings?|skinless)\b", " ".join(text for _, text in texts)):
            return meat, "food_commodity"
    label, kind, column = first_material(texts, category in HOST_GROUPS)
    if label and not (category == "Food" and kind == ENVIRONMENT):
        return _refine(label, row), "sample_material" if column in {"Sample Type", "Isolation Source"} else "sample_material_" + re.sub(r"[^a-z]+", "_", column.lower().removeprefix("submitted ")).strip("_")
    earlier = str(row.get("Sample_Type_SD") or "")
    said = " ".join(text for _, text in texts)
    # "Urinary tract infection" and "soft tissue infection" name a disease, not a specimen.
    if earlier in {"urine", "tissue", "bloodstream", "blood", "biopsy/tissue"} and not re.search(r"\burin(?!ary tract inf)|\btissue\b(?! infect)|\bblood|\bbiops", said):
        return "", "missing"
    if "human, animal" in said:
        return "", "missing"
    if earlier == "body fluid/aspirate (not specified)" and category not in HOST_GROUPS:
        return "", "missing"
    if earlier in KNOWN_SAMPLES:
        return earlier, str(row.get("Sample_Type_SD_Method") or "")
    if earlier in {"bodily fluid", "aspirate", "secretion", "body fluid"} and category not in HOST_GROUPS:
        return "", "missing"
    return KEPT_SAMPLE.get(earlier, ""), "renamed_label" if earlier in KEPT_SAMPLE else "missing"


def environment_medium(row: Mapping[str, Any]) -> tuple[str, str]:
    text = _value(row, "Environment Medium")
    label, kind = material(text, row.get("Source_Category_SD") in HOST_GROUPS, True) if text else ("", "")
    sample = str(row.get("Sample_Type_SD") or "")
    if text.startswith("aquatic") and MATERIAL_KIND.get(sample) == ENVIRONMENT:
        return sample, "sampled_material"
    if label:
        return _refine(label, row), "environment_medium"
    if MATERIAL_KIND.get(sample) == ENVIRONMENT and row.get("Source_Category_SD") not in {"Human", "Food"}:
        return sample, "sampled_material"
    if text and food_material(text) and food_material(text) not in _MEATS and (row.get("Source_Category_SD") == "Food" or re.search(r"\bferment|\bhoney$|\bwine$|\bbeer$", text)):
        return food_material(text), "environment_medium"
    earlier = str(row.get("Environment_Medium_SD") or "")
    if earlier in KNOWN_MEDIA:
        return earlier, str(row.get("Environment_Medium_SD_Method") or "")
    if earlier in KEPT_MEDIUM:
        return KEPT_MEDIUM[earlier], "renamed_label" if KEPT_MEDIUM[earlier] else "missing"
    label, kind = material(earlier)
    return (label, "renamed_label") if label and kind == ENVIRONMENT else ("", "missing")


_GROUPS = tuple((group, re.compile(pattern)) for group, pattern in (
    ("Swab", r"swab"),
    ("Host excretion or gut sample", r"^(?:feces/stool|(?:gut|cecal|rumen) (?:content|sample \(material not stated\))|gastric contents|urine|saliva|milk|human milk|semen|mucus|sputum|menstrual fluid|bile)$"),
    ("Host body fluid or lesion material", r"fluid$|^blood$|cord blood|aspirate|hemolymph|bone marrow|^pus|exudate|dental (?:plaque|calculus)"),
    ("Host tissue or body site", r"specimen|^(?:lung|liver|spleen|kidney|heart|brain|bone|muscle|intestinal|sponge|coral|gastric|placental|dental) ?.*tissue|^(?:lymph node|gill|feather|hair/wool|biopsy/tissue)|medical device"),
    ("Plant, algal or fungal material", r"^plant (?!litter)|root nodule|algal|lichen|fungal|^wood$"),
    ("Wastewater, sludge or waste", r"wastewater|sewage|sludge|effluent|leachate|bioreactor|compost|manure|poultry litter|mine tailings|waste material"),
    ("Sediment", r"sediment"), ("Soil, rock or ice", r"soil|peat|sand$|rock|ice/snow|plant litter|crude oil|hydrothermal vent deposit"),
    ("Water", r"water|hydrothermal fluid|mine drainage"), ("Biofilm or microbial mat", r"biofilm|microbial mat"), ("Air or dust", r"^(?:air|dust)"), ("Other environmental material", r"plastic|environmental material|marine material|organic material|biological product|culture medium"),
))


def material_group(label: str) -> str:
    """The broad group above a sample type or medium."""
    if not label:
        return ""
    if label in {"produced water/fracturing fluid", "hydrothermal fluid"}:
        return "Water"
    if label == "environmental surface/swab":
        return "Environmental surface"
    if label == CARCASS or (label in FOOD_LABELS and label != "carcass") or label in {"carcass", "food (type not stated)"}:
        return "Food"
    return next((group for group, pattern in _GROUPS if pattern.search(label)), "Other")


# A few words that place a sample when no label, host or package did. The first that fits wins.
_LAST_RESORT = tuple((category, re.compile(pattern)) for category, pattern in (
    ("Laboratory", r"\bsynthetic (?:metagenome|biome|communit\w*)|\bin vitro\b|\bevolution experiment|\bpassag(?:e|ing)\b|\blab(?:oratory)?[- ](?:strain|stock|adapted|evolved|collection)|\btransconjugant|\btransformant|"
                   r"\bphage[- ]resistant|\bexposure to phage|\bproficiency (?:panel|test)|\bstrain bank|\bculture collection|\bcollections? of micro\w*|\bmutant\b|\bknock-?out|\bmock communit"),
    ("Wastewater and engineered", r"^engineered$|\bengineered (?:system|environment|biome)"),
    ("Food", r"\bfermentation\b|\bprobiotic|\bcooked product|\bcommercial product|\bcosmetic food"),
    ("Farm and food production", r"^(?:\w+ )?farms?$|^restaurants?$|\bfood service\b|^bakery$"),
    ("Animal", r"\bhide\b|^animal[- ]associated|\bannelid\b|\bnematoda\b|\bslaughter(?:ed)? animal|\bgallus\b|\blive ?stock\b"),
    ("Host type not stated", r"^host(?:[- ]associated)?(?: habitat| metagenome)?$|\bclinical isolate|\bpatient"),
    ("Natural environment", r"\bfossil\b|\bseep\b|\bintertidal\b|\bterrestrial (?:biome|habitat|ecosystem)|\bwoodland\b|\bforest\b|\brainforest\b|\bmeadow\b|\bsnow\b"),
    ("Environment type not stated", r"^metal(?:/plastic)?$|\bsurfaces?\b|\bgloves?\b|\btools?\b|\bfilter sock|\bwipes\b|\bcosmetic|\bconsumer product|\bequipment\b|\bterrestrial\b|\baquatic\b|\bbiofilm\b"),
))
_NATURAL = re.compile(r"soil|sediment|sea|groundwater|spring|estuar|brine|lake|river|surface water|fresh water|saline|ice/snow|peat|permafrost|sand$|rock|microbial mat|hydrothermal|plant litter|rain")
_ENGINEERED = re.compile(r"wastewater|sewage|sludge|bioreactor|leachate|industrial|compost|mine (?:drainage|tailings)|drinking|produced water")
ANIMAL_OR_FOOD, PLANT_OR_FOOD = "Animal or animal food (not stated)", "Plant or plant food (not stated)"
_ANIMAL_COMMODITIES = set(MEAT_LABELS) | {"egg", "fish", "shrimp/prawn", "crab/lobster/crayfish", "oyster", "clam/mussel/scallop", "squid/octopus/snail", "seafood (type not stated)", "edible offal"}
_PLANT_COMMODITIES = {
    "herb", "lettuce", "spinach", "cabbage/kale", "leafy greens (other)", "broccoli/cauliflower", "tomato", "cucumber", "pepper (fresh)", "onion/garlic", "carrot", "potato", "celery", "squash/pumpkin", "radish/beet/turnip",
    "eggplant", "corn", "mushroom", "melon", "papaya", "mango", "berry", "grape/raisin", "apple", "citrus fruit", "stone fruit", "banana/plantain", "coconut", "fruit (type not stated)", "tree nut", "peanut", "edible seed", "rice",
    "bean/legume", "vegetable (type not stated)", "avocado/guacamole", "sprouts",
}
_CUT_OR_PRODUCT = re.compile(r"\b(?:meat|breast|wings?|thighs?|ground|minced|nuggets?|cooked|retail|frozen|smoked|fillets?|product|fresh-?cut|sliced|raw|packaged|sample from (?:a )?(?:market|store|supermarket))\b")
LABEL_OF_CATEGORY = {
    "Human": "human material (clinical status not stated)", "Animal": "animal-associated material", "Plant": "plant-associated material", "Other host (alga, fungus, protist)": "alga/fungus/protist-associated material",
    "Host type not stated": "clinical/host-associated material", "Environment type not stated": "environmental material", ANIMAL_OR_FOOD: "animal or animal food (not stated)", PLANT_OR_FOOD: "plant or plant food (not stated)",
    "Food": "food/food product", "Laboratory": "laboratory environment", "Wastewater and engineered": "bioreactor/engineered system", "Farm and food production": "agricultural environment",
}
_NATURAL_LABELS = (
    ("marine/coastal environment", re.compile(r"seawater|marine|coastal|deep-sea|estuarine|hydrothermal")), ("groundwater/subsurface", re.compile(r"groundwater|subsurface|aquifer")),
    ("geothermal/geologic environment", re.compile(r"hot spring|rock|oil|microbial mat")), ("freshwater/inland water", re.compile(r"lake|river|fresh water|surface water|spring water|pond|rain")),
    ("sediment (setting not stated)", re.compile(r"^sediment$")), ("water (type not stated)", re.compile(r"water$|brine")), ("soil/terrestrial environment", re.compile(r"soil|sand|peat|litter|ice|root")),
)


def last_category(row: Mapping[str, Any]) -> tuple[str, str]:
    """A category for the few genomes whose words fit no source label."""
    kind = MATERIAL_KIND.get(str(row.get("Sample_Type_SD") or row.get("Environment_Medium_SD") or ""), "")
    source = _value(row, "Isolation Source") or _value(row, "Submitted Food Product") or _value(row, "Environment Medium")
    commodity = food_material(source) if source else ""
    host = str(row.get("Source_Category_SD_Method") or "") == "animal_or_food_not_stated"
    if commodity in _PLANT_COMMODITIES:
        return ("Food" if _CUT_OR_PRODUCT.search(source) else PLANT_OR_FOOD), "isolation_source"
    if commodity in _ANIMAL_COMMODITIES or re.search(r"\bmilk\b", source):
        return ("Food" if _CUT_OR_PRODUCT.search(source) and "milk" not in source else ANIMAL_OR_FOOD), "isolation_source"
    if commodity:
        return "Food", "isolation_source"
    if host:
        return (PLANT_OR_FOOD if row.get("Host_Phylum") == "Streptophyta" or row.get("Host_SD") == "Viridiplantae" else ANIMAL_OR_FOOD), "animal_or_food_not_stated"
    material_label = str(row.get("Sample_Type_SD") or row.get("Environment_Medium_SD") or "")
    if kind == HOST:
        other = "Plant" if re.match(r"plant |root nodule", material_label) else "Animal" if re.match(r"sponge|coral|gill|feather|hemolymph", material_label) else ""
        other = other or ("Other host (alga, fungus, protist)" if re.match(r"algal|lichen|fungal", material_label) else "")
        return other or "Host type not stated", "sample_material"
    if kind == ENVIRONMENT:
        if material_label in {"manure", "poultry litter/bedding"}:
            return "Farm and food production", "sample_material"
        return ("Wastewater and engineered" if _ENGINEERED.search(material_label) else "Natural environment" if _NATURAL.search(material_label) else "Environment type not stated"), "sample_material"
    for column in ("Isolation Source", "Environment Medium", "Environment (Local Scale)", "Environment (Broad Scale)", "Submitted Metagenome Source", "Sample Type"):
        text = _value(row, column)
        for category, pattern in _LAST_RESORT if text else ():
            if pattern.search(text):
                return category, "submitted_words"
    # A named disease needs a patient or an animal.
    return ("Host type not stated", "host_disease") if row.get("Host_Disease_SD") else ("", "")


def fill_category(row: dict[str, Any], *, broad: Any) -> bool:
    """Returns True when the category was empty and could be filled."""
    filled = False
    if not str(row.get("Source_Category_SD") or ""):
        category, method = last_category(row)
        if category:
            row["Source_Category_SD"], row["Source_Category_SD_Method"] = category, method
            filled = True
    source = _value(row, "Isolation Source")
    if source and not str(row.get("Isolation_Source_SD") or "") and not is_laboratory_form(source) and source not in {"dna", "metagenome", "genomic dna"}:
        label = LABEL_OF_CATEGORY.get(str(row.get("Source_Category_SD") or ""), "")
        if row.get("Source_Category_SD") == "Natural environment":
            found = str(row.get("Sample_Type_SD") or row.get("Environment_Medium_SD") or "")
            label = next((name for name, pattern in _NATURAL_LABELS if pattern.search(found)), "environmental material")
        if label.startswith("human") and (row.get("Host_Disease_SD") or row.get("Host_Health_State_SD") == "diseased"):
            label = "human clinical material"
        if label == "animal-associated material" and (str(row.get("Host_Disease_SD") or "") not in {"", "healthy/no disease reported"} or row.get("Host_Health_State_SD") == "diseased"):
            label = "animal clinical material"
        if label:
            _put(row, "Isolation_Source_SD", label, "source_category")
            row["Isolation_Source_SD_Broad"] = broad(label)
    return filled


_MAG = re.compile(r"\bmetagenom\w*[- ]?(?:assembl\w*|bin\w*|derived)|\bmags?\b|\bmetagenomic bin|\bpopulation genome|\bgenome bin")
_SAG = re.compile(r"\bsingle[- ]?(?:cell )?amplified|\bsags?\b|\bwga-?x\b|\bamplified by mda\b")
_BINOMIAL = re.compile(r"[A-Z][a-z]+ (?!sp\b|bacterium|cyanobacterium)[a-z]{3,}")
_MIXED = re.compile(r"\benrich\w*|\bmixed culture|\bco-?culture|\bconsorti\w*|\bmicrobial community|\bnon-?axenic")
_ISOLATE = re.compile(r"\bisolat\w*|\bpure culture|\bmono-?(?:isolate|culture)|\baxenic|\bcell cul\w*|\bbacterial cultur\w*|\bwhole organism|\bsingle colony|\bcolon(?:y|ies)\b|\bstrain\b|\bcultured? bacter\w*|\bclon(?:e|al)\b|^cultures?$|\bplate culture|\bmicrobial culture")


def genome_type(row: Mapping[str, Any]) -> tuple[str, str]:
    """Whether the genome comes from an isolate, a metagenome or a single cell."""
    package = str(row.get("Submitted Package") or "")
    if package.startswith("MIMAG"):
        return "metagenome-assembled genome", "ncbi_package"
    if package.startswith("MISAG"):
        return "single-cell genome", "ncbi_package"
    sample, title, source = (_value(row, column) for column in ("Sample Type", "BioSample Title", "Isolation Source"))
    about = f"{title} {_value(row, 'BioSample Description')[:200]}"
    for text, method in ((sample, "sample_type"), (about, "biosample_title"), (source, "isolation_source")):
        if _SAG.search(text):
            return "single-cell genome", method
        if _MAG.search(text):
            return "metagenome-assembled genome", method
    if re.search(r"\bsingle[- ]cells?\b", f"{sample} {source}"):
        # For a named species, "single cell" is mostly written for a single colony.
        return ("", "missing") if _BINOMIAL.match(str(row.get("Organism Name") or "")) else ("single-cell genome", "sample_type")
    if _value(row, "Submitted Metagenome Source"):
        return "metagenome-assembled genome", "metagenome_source"
    organism = str(row.get("Organism Name") or "")
    cultured = not re.search(r"(?i)\buncultured\b|\bmetagenome\b|^candidatus\b|\bendosymbiont\b|\bsymbiont of\b", organism)
    if _MIXED.search(sample):
        return "enrichment or mixed culture", "sample_type"
    if _ISOLATE.search(sample):
        return "isolate genome", "sample_type"
    if cultured and re.match(r"(?:Pathogen|Microbe|OneHealthEnteric|MIGS\.ba|Beta-lactamase)", package):
        return "isolate genome", "ncbi_package"
    # Checklists of the European archive for sequenced isolates of pathogens.
    if cultured and re.match(r"ERC0000(?:28|29|41|44|45)\b", str(row.get("Submitted Checklist") or "")):
        return "isolate genome", "ena_checklist"
    if cultured and re.search(r"\bisolate(?:s|d)?\b|\bstrains?\b|\bcultured\b", about) and not re.search(r"\bun-?cultured\b|\bculture[- ]independent\b", about):
        return "isolate genome", "biosample_title"
    # In 800 random genomes with nothing but a strain name, one was from a metagenome and one from a single cell.
    if cultured and _value(row, "Organism Infraspecific Names Strain") and not re.search(r"\bSCGC\b|^\w+ bacterium\b", organism):
        return "isolate genome", "strain_name"
    # NCBI marks assemblies from metagenomes in their records. In the blind test of 10,000 genomes, all 128 cultured organisms without any such sign were isolates.
    if cultured and not _value(row, "Submitted Metagenome Source") and not re.search(r"\bSCGC\b|\bCAG[:-]|\bJGI 0|^(?:\w+ )?(?:\w+ )?bacterium\b|\bsymbiont\b|\bUBA\d|\bMAG\b", organism) and not re.search(r"\bmetagenom\w*|\bsymbiont\b|\bbins?\b|\benrich\w*|\bun-?cultured\b", f"{about} {source} {sample}"):
        return "isolate genome", "no_sign_of_metagenome"
    return "", "missing"


@lru_cache(maxsize=1)
def ontology_terms() -> dict[tuple[str, str], tuple[str, str, str]]:
    path = Path(__file__).resolve().parent / "standardization" / "label_ontology_terms.csv"
    if not path.exists():
        return {}
    with path.open(encoding="utf-8", newline="") as handle:
        return {(item["field"], item["label"]): (item["ontology_id"], item["ontology_term"], item["match"]) for item in csv.DictReader(handle)}


_ID_FIELDS = {
    f"{name}_SD": f"{name}_Ontology_ID"
    for name in ("Isolation_Source", "Isolation_Site", "Environment_Broad_Scale", "Environment_Local_Scale", "Environment_Medium", "Sample_Type", "Host_Disease", "Host_Health_State")
}
_VOCABULARY = {"Sample_Type_SD": "material", "Environment_Medium_SD": "material"}
KNOWN_SAMPLES = set(ALL_MATERIALS) | set(FOOD_LABELS) | set(KEPT_SAMPLE.values())
KNOWN_MEDIA = set(ALL_MATERIALS) | {value for value in KEPT_MEDIUM.values() if value} | set(FOOD_LABELS)


def _put(row: dict[str, Any], column: str, value: str, method: str | None = None) -> None:
    if str(row.get(column) or "") != value:
        row[column] = value
        row[f"{column}_Detail"] = value
    if method is not None:
        row[f"{column}_Method"] = method


def reread_in_context(row: dict[str, Any], *, broad: Any) -> bool:
    """Returns True when a word had been taken for something else."""
    label = corrected_label(row)
    if not label or label == str(row.get("Isolation_Source_SD") or ""):
        return False
    _put(row, "Isolation_Source_SD", label, IN_CONTEXT)
    row["Isolation_Source_SD_Broad"] = BROAD_BY_LABEL.get(label) or broad(label)
    row["Source_Category_SD"], row["Source_Category_SD_Method"] = CATEGORY_BY_LABEL.get(label, ""), "isolation_source"
    return True


def finish_labels(row: dict[str, Any], *, broad: Any) -> None:
    earlier_places = [PLACES[label] for label in (str(row.get("Sample_Type_SD") or ""), str(row.get("Environment_Medium_SD") or "")) if label in PLACES]
    reread_in_context(row, broad=broad)
    for _ in range(2):
        for column, function in (("Sample_Type_SD", sample_type), ("Environment_Medium_SD", environment_medium)):
            label, method = function(row)
            _put(row, column, label, method)
            row[f"{column}_Broad"] = material_group(label)
        # A new category, such as Food, changes how the words for the sample are read.
        filled = fill_category(row, broad=broad)
        if not reread_in_context(row, broad=broad) and not filled:
            break
    reviewed_labels.review(row, _put, broad=lambda label: BROAD_BY_LABEL.get(label) or broad(label), group_of=material_group)
    stated_elsewhere.complete(row, _put, broad=lambda label: BROAD_BY_LABEL.get(label) or broad(label), group_of=material_group, category_of=CATEGORY_BY_LABEL, known=KNOWN_SAMPLES)
    if earlier_places and not str(row.get("Environment_Local_Scale_SD") or ""):
        _put(row, "Environment_Local_Scale_SD", earlier_places[0], "place_named_as_sample")
    for column, names in MERGED.items():
        label = str(row.get(column) or "")
        if label in names:
            _put(row, column, names[label])
    row["Genome_Type_SD"], row["Genome_Type_SD_Method"] = genome_type(row)
    terms = ontology_terms()
    for column, target in _ID_FIELDS.items():
        row[target] = terms.get((_VOCABULARY.get(column, column), str(row.get(column) or "")), ("", "", ""))[0]


def ontology_match(field: str, label: str) -> str:
    """"exact", "close" or "broader": how well the official term covers the label."""
    return ontology_terms().get((_VOCABULARY.get(field, field), label), ("", "", ""))[2]
