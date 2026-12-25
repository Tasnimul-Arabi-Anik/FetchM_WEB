"""Two-level isolation source: the final label and the broad category above it.

Level 2 is Isolation_Source_SD. This step merges leftover labels, separates
human, animal and other hosts, and names the setting of environmental samples.
It only makes a generic label more specific, so running it twice changes nothing.

Level 1 is Source_Category_SD, one of CATEGORIES. A genome whose source is blank
can still have a category when the submitter named a host; the method says so.

Compared with GOLD (environmental, host-associated, engineered), EnteroBase
Source Niche and the NCBI One Health Enteric source types. See
docs/ISOLATION_SOURCE_CATEGORIES.md.
"""

from __future__ import annotations

import re
from typing import Any, Mapping

from source_review import COMBINED, HOST_ASSOCIATED, _CLINICAL_WORDS, _HOST_TEXT, _NEGATED, _NOT_A_DISEASE, _SPECIMEN_TEXT, _set
from submitted_evidence import _HOST_WORDS, _MATERIAL, _NOT_THE_HOST, _PLANT_WORDS, _clean, environment_texts, evidence_method, ifsac_source, package_category

HUMAN_CLINICAL = "human clinical material"
HUMAN_NON_CLINICAL = "human non-clinical material"
HUMAN_NOT_STATED = "human material (clinical status not stated)"
ANIMAL_CLINICAL = "animal clinical material"
ANIMAL = "animal-associated material"
PLANT = "plant-associated material"
OTHER_HOST = "alga/fungus/protist-associated material"
ENVIRONMENT = "environmental material"
MARINE = "marine/coastal environment"
FRESH = "freshwater/inland water"
GROUND = "groundwater/subsurface"
SOIL = "soil/terrestrial environment"
SEDIMENT = "sediment (setting not stated)"
GEOLOGIC = "geothermal/geologic environment"
WATER = "water (type not stated)"
AIR = "air"
WASTE = "wastewater/organic waste"
ENGINEERED = "bioreactor/engineered system"
BUILT = "built environment"
LABORATORY = "laboratory environment"
AGRICULTURAL = "agricultural environment"
FOOD_PROCESSING = "food processing environment"
# "Chicken" or "lettuce" alone can be the living animal or plant, or food from it. The words do not say which.
ANIMAL_OR_FOOD = "animal or animal food (not stated)"
PLANT_OR_FOOD = "plant or plant food (not stated)"

_GROUPS = {
    "Human": (HUMAN_CLINICAL, HUMAN_NON_CLINICAL, HUMAN_NOT_STATED),
    "Animal": (ANIMAL_CLINICAL, ANIMAL),
    "Plant": (PLANT,),
    "Other host (alga, fungus, protist)": (OTHER_HOST,),
    "Host type not stated": (COMBINED,),
    "Food": (
        "food/food product", "poultry meat/product", "turkey meat/product", "pork/meat product", "beef/meat product", "meat product",
        "seafood/aquatic food product", "dairy food", "egg product", "plant/produce food product", "fermented food/beverage",
    ),
    "Animal or animal food (not stated)": (ANIMAL_OR_FOOD,),
    "Plant or plant food (not stated)": (PLANT_OR_FOOD,),
    "Farm and food production": (AGRICULTURAL, FOOD_PROCESSING, "food/animal-production swab", "animal feed"),
    "Healthcare environment": ("healthcare facility", "healthcare-associated environment"),
    "Natural environment": (MARINE, FRESH, GROUND, SOIL, SEDIMENT, GEOLOGIC, WATER, AIR),
    "Wastewater and engineered": (WASTE, ENGINEERED, BUILT),
    "Laboratory": ("culture", LABORATORY),
    "Environment type not stated": (ENVIRONMENT,),
}
CATEGORIES = tuple(_GROUPS)
CATEGORY_BY_LABEL = {label: category for category, labels in _GROUPS.items() for label in labels}

# Legacy Isolation_Source_SD_Broad values for the new labels.
BROAD_BY_LABEL = {
    HUMAN_CLINICAL: COMBINED, HUMAN_NON_CLINICAL: COMBINED, HUMAN_NOT_STATED: COMBINED, ANIMAL_CLINICAL: COMBINED, ANIMAL: COMBINED,
    ANIMAL_OR_FOOD: "food/host-associated material", PLANT_OR_FOOD: "food/host-associated material",
    OTHER_HOST: "host-associated context", MARINE: ENVIRONMENT, FRESH: ENVIRONMENT, GROUND: ENVIRONMENT, WATER: "water", SOIL: "soil", SEDIMENT: "sediment",
    GEOLOGIC: "environmental/geologic material", ENGINEERED: "wastewater/organic waste", BUILT: "built environment", LABORATORY: "laboratory environment",
}

_MERGE = {
    "ground chicken": "poultry meat/product", "poultry meat": "poultry meat/product", "salmon": "seafood/aquatic food product",
    "oyster product": "seafood/aquatic food product", "fermented milk/dairy product": "dairy food", "fermented food": "fermented food/beverage",
    "culture/isolate": "culture", "plant root/rhizosphere": PLANT, "farm": AGRICULTURAL, "freshwater": FRESH, "sink": BUILT, "drain": BUILT,
    "clinical fluid/material": COMBINED, "clinical sample": COMBINED, "respiratory sample": COMBINED, "respiratory tract": COMBINED,
    "tissue": COMBINED, "blood-derived material": COMBINED, "host-associated context": HOST_ASSOCIATED,
    "sponge": HOST_ASSOCIATED, "gill": HOST_ASSOCIATED, "peanut butter": "plant/produce food product", "kratom": "plant/produce food product",
    "meat": "meat product", "seafood": "seafood/aquatic food product", "sea ice": MARINE, "marine": MARINE, "wood": PLANT, "leaf tissue": PLANT,
    "culture medium": "culture", "bacterial culture": "culture", "cryoconite": SOIL, "compost": WASTE, "concentrate for dairy cows": "animal feed",
    "bile": COMBINED, "ascites": COMBINED,
}
_MERGE.update(dict.fromkeys((
    "body fluid", "bodily fluid", "cloacal sample", "cloacal swab", "oropharyngeal/throat swab", "gastric tissue", "catheter", "secretion",
    "nasopharynx/oropharynx", "biopsy", "cerebrospinal fluid",
), COMBINED))
_NO_SOURCE = {"DNA extract", "source/sample material", "food poisoning", "food poisoning incident", "food poisoning outbreak"}
# These say what was handled, not where it came from; the detail is in Sample_Type_SD.
_CORE_OF_FOOD = {"dairy food": "dairy food", "food": "food/food product", "meat": "meat product"}

# Sample types that are themselves a food, a place or a material. They had made the source look like host material.
_FOOD_BY_SAMPLE_TYPE = {
    **dict.fromkeys(("salmon", "catfish product", "prawn product", "seafood"), "seafood/aquatic food product"), "ice cream": "dairy food",
    **dict.fromkeys(("kratom", "tree nut", "peanut butter", "grain product", "avocado", "cilantro", "enoki mushroom"), "plant/produce food product"),
    "food": "food/food product", "probiotic product": "food/food product", "feed": "animal feed",
}
_SOURCE_BY_SAMPLE_TYPE = {
    **_FOOD_BY_SAMPLE_TYPE, "wood": PLANT, "leaves": PLANT, "root": PLANT, "farm": AGRICULTURAL, "fluff/lint material": AGRICULTURAL, "wildlife": ANIMAL,
    "liquid culture": "culture", "laboratory culture": "culture", "laboratory": LABORATORY, "deciduous forest": SOIL, "stream": FRESH,
}
_PLACE_SAMPLE_TYPES = ("ice core", "core", "sink", "drain", "surface layer", "terrestrial environment", "produced fluids", "stream", "laboratory", "environmental sample")
_POULTRY_CUT = re.compile(r"\bbreasts? \((?:blsl|thin)|\bbreast tenders|\bthin sliced breast|\bch?ic\w*en breasts?\b")

_NOT_A_HOST_NAME = re.compile(r"\b(?:institut\w*|cent(?:er|re)|hospital|universit\w*|laborator\w*|collection|device|clinic|department|agency)\b", re.I)
_MISSING = {"", "absent", "missing", "unknown", "not applicable", "not collected", "not provided", "not available", "na", "n/a", "none", "other", "null", "-"}
_ANIMAL_PHYLA = {
    "Chordata", "Arthropoda", "Mollusca", "Nematoda", "Annelida", "Echinodermata", "Cnidaria", "Porifera", "Platyhelminthes", "Bryozoa", "Rotifera",
    "Ctenophora", "Tardigrada", "Hemichordata", "Placozoa", "Nemertea", "Xenacoelomorpha", "Brachiopoda", "Priapulida", "Acanthocephala",
}
_OTHER_HOST_NAMES = re.compile(r"\b(?:fungi|phaeophyceae|macrocystis|sargassum|saccharina|laminaria|ectocarpus|fucus|undaria|ulva|algae?|diatoms?|lichens?)\b", re.I)
_OTHER_HOST_TEXT = re.compile(r"\b(?:\w*algae?l?|macroalg\w*|seaweeds?|kelps?|lichens?|lobaria|cladonia|peltigera|ciliates?|dinoflagellates?|diatoms?|phycosphere|protists?)\b")
_ANIMAL_TEXT = re.compile(r"\b(?:sponges?|grubs?|corals?|oysters?|insects?|honeybees?|cetaceans?|molluscs?|crustaceans?|invertebrates?|fish|rimicaris|epibionts?|worms?|spiders?)\b")
# Named in Isolation Source alone, these can be the living animal or meat, fish or shellfish on sale.
_NAMED_HUMAN = re.compile(r"\b(?:humans?|homo sapiens|patients?|infants?|child(?:ren)?|adults?|women|woman|volunteers?|participants?|g dna)\b")
_NAMED_ANIMAL = re.compile(
    r"\b(?:animals?|mouse|mice|rats?|rodents?|pigs?|piglets?|swine|porcine|cattle|cows?|bovine|calf|calves|buffalo|yaks?|chickens?|poultry|broilers?|hens?|birds?|pigeons?|ducks?|pets?|"
    r"goose|geese|turkeys?|avian|gallus gallus|bos taurus|sus scrofa|ovis aries|capra hircus|equus caballus|felis catus|odocoileus|cervus|pan paniscus|gorilla|thylogale|pademelons?|petaurus|petauroides|gliders?|antilocapra|castor canadensis|ursus|sheep|ovine|lambs?|goats?|caprine|horses?|equine|donkeys?|camels?|dogs?|canine|canis|cats?|feline|rabbits?|deer|monkeys?|macaques?|chimpanzees?|"
    r"pan troglodytes|gorillas?|baboons?|lemurs?|bats?|fish|shrimps?|oysters?|insects?|larvae|mosquito(?:es)?|ticks?|termites?|bees?|honeybees?|worms?|waxworms?|snails?|snakes?|"
    r"lizards?|frogs?|toads?|amphibians?|tortoises?|turtles?|elephants?|pandas?|seals?|whales?|dolphins?|kangaroos?|marmots?|wildlife)\b"
)
_FOOD_ANIMALS = {"Gallus", "Meleagris", "Anas", "Anser", "Bos", "Sus", "Ovis", "Capra", "Bubalus", "Coturnix", "Numida"}
_FOOD_CLASSES = {"Aves", "Mammalia", "Actinopteri", "Actinopterygii", "Bivalvia", "Malacostraca", "Gastropoda", "Cephalopoda"}

_HUMAN_HEALTHY = re.compile(
    r"\b(?:healthy|asymptomatic|carriage|carriers?|coloni[sz]\w*|commensals?|volunteers?|(?:active |rectal |nasal )?screening(?: swabs?| samples?)?|surveillance swabs?|"
    r"non[- ]?hospitali[sz]ed)\b"
)
_HUMAN_CLINICAL = re.compile(
    r"\b(?:invasive|(?:normally )?sterile|cystic fibrosis|cf|listeriosis|tuberculosis|fever|hospitali[sz]ed|cases?|wounds?|ulcers?|abscess\w*|catheters?|"
    r"intensive care|icu|sepsis|septic\w*|discharge|fractures?|clinical laboratory|pathogen\.cl)\b"
)
_CLINICAL_SPECIMENS = {
    "blood", "urine", "cerebrospinal fluid", "sputum", "pus", "abscess", "wound swab", "clinical sample", "clinical material", "bile", "ascites",
    "tracheal aspirate/secretion", "bronchoalveolar lavage fluid", "bronchial wash/lavage", "pleural fluid", "synovial fluid", "peritoneal fluid",
    "bodily fluid", "aspirate", "drainage", "effusion", "gastric biopsy", "biopsy", "respiratory sample", "catheter",
}
_CLINICAL_SITES = {"wound", "abscess", "lower respiratory tract/bronch/pleural cavity", "bloodstream", "bone/joint", "sterile body site"}
_METAGENOME = re.compile(r"metagenom|\bmag\b|microbiome", re.I)

_MARINE_TEXT = re.compile(
    r"\b(?:marine|ocean\w*|seas?|seawater|mangroves?|salt ?marsh\w*|tidal\w*|intertidal|mudflats?|coast\w*|estuar\w*|gulf|bay|inlet|fjord|hadal|abyss\w*|hydrothermal|"
    r"cold seeps?|deep[- ]?sea|seamounts?|beach|coral reefs?|brackish|lagoons?|sub ?seafloor|guaymas)\b"
)
_FRESH_TEXT = re.compile(r"\b(?:lakes?|lacustrine|rivers?|riverine|streams?|creeks?|ponds?|reservoirs?|wetlands?|freshwater|riparian|canals?|springs?|bayou|bog|swamp|aquarium|dams?|rain\w*|snow\w*)\b")
_GROUND_TEXT = re.compile(r"\b(?:aquifers?|fracture fluids?|groundwaters?|boreholes?|well ?water|wells?|subsurface|aspo hrl|olkiluoto)\b")
_GEOLOGIC_TEXT = re.compile(r"\b(?:hot ?springs?|thermal springs?|geothermal|travertine|volcan\w*|fumaroles?|caves?|lava tubes?|speleothems?|stalactites?|mines?|mine drainage|tailings?|oil ?fields?|oil reservoirs?|petroleum|shales?|coal\w*|salterns?|brine)\b")
_REACTOR_TEXT = re.compile(r"\b(?:bio)?reactors?\b|\b(?:anammox|mesocosms?|microcosms?|fuel cells?|fermenters?|biofilters?|electrodes?|biogas|sand ?filters?)\b")
_WASTE_TEXT = re.compile(r"\b(?:waste ?waters?|sewage|sludge|w{1,2}tps?|digesters?|digestate|landfill|leachate|compost\w*|effluents?|influents?)\b")
_SOIL_TEXT = re.compile(r"\b(?:soils?|permafrost|peat\w*|tundra|desert|forest|grassland|cryoconite|glaci\w*|biocrusts?|rock)\b")
_BUILT_TEXT = re.compile(r"\b(?:subway|(?:metro|train|railway) stations?|drinking water|tap water|potable|cooling (?:tower|system)s?|household|indoor|clean ?rooms?|factor(?:y|ies)|kitchen sinks?|plumbing|dust|spacecraft|air conditioning|swimming pools?|ice machines?|sinks?|drains?|showers?|faucets?|(?:trash|garbage|rubbish) (?:bins?|cans?))\b")
_HEALTHCARE_TEXT = re.compile(r"\b(?:hospitals?|wards?|icus?|bed ?rails?|patient rooms?|clinics?|nursing homes?)\b")
_HOSPITAL_OBJECT = re.compile(r"\b(?:sinks?|drains?|bed ?(?:rail|side)s?|floors?|surfaces?|environment\w*|toilets?|taps?|faucets?|door ?handles?|water|air)\b")
_FARM_TEXT = re.compile(r"\b(?:drag swabs?|farms?|barns?|broilers?|poultry|livestock|troughs?|aquaculture|hatchery|slurry|manure|litter|feedlots?)\b")
_FOOD_PLANT_TEXT = re.compile(r"\b(?:production environment|processing|food[- ]contact|deli|(?:milk powder|food|dairy|feed) manufactur\w*|bakery|kitchen(?! sink)|cold[- ]storage|conveyor|slicer|slaughter\w*|abattoir|food prep|produce (?:area|prep)|walk[- ]?in cooler)\b|\bdrain[- ](?:produce|seafood|dairy)|\bdairy drain")
_ANIMAL_PART = re.compile(r"^(?:fore|mid|hind)?gut$|^(?:gills?|coral skeleton|skeleton|tissue|whole (?:body|organism|animal)|hemolymph|skin|mucus)$|\b(?:digestive tract|intestin\w*|hindgut|midgut|foregut|gills?|hepatopancreas)\b")
_HUMAN_PART = re.compile(r"\b(?:dental|plaque|gingiva\w*|subgingival|supragingival|molars?|tooth|teeth|oral|nasal|skin of)\b")
_SURROUNDINGS = re.compile(r"\b(?:water|sediment|soil|ponds?|tank|environment\w*)\b")
_FACTORY_PLANT = re.compile(r"\b(?:fertili[sz]er|power|chemical|treatment|processing|pharmaceutical|steel|nuclear|ethanol|sugar|paper|cement|desalination|packing) plants?\b")
_PLANT_PART = re.compile(r"\b(?:rhizosphere|roots?|leaf|leaves|stems?|seeds?|nodules?|endophyt\w*|phyll\w*|flowers?|fruits?|bark|seedlings?)\b")
_SWABBED_OBJECT = re.compile(r"\b(?:drag swabs?|boots?|boards?|floors?|trucks?|tables?|counters?|surfaces?|equipment|kni(?:fe|ves)|crates?|belts?|doors?|walls?|faucets?|handles?)\b")
_NOT_INFORMATIVE = re.compile(r"^human,? animal,? (?:or|and) environmental$")

_WASTE_MEDIA = {"wastewater", "domestic wastewater", "hospital wastewater", "sewage", "activated sludge", "sludge", "leachate", "compost", "biological waste material", "industrial wastewater"}
_MARINE_MEDIA = {"marine", "seawater", "marine sediment", "tidal flat sediment", "salt marsh sediment", "sea ice", "brackish water", "estuarine water", "marine water"}
_FRESH_MEDIA = {"freshwater", "lake water", "river water", "pond water", "surface water", "spring water", "canal water", "surface/open water", "pond sediment", "freshwater sediment", "Oyster pond"}
_GROUND_MEDIA = {"groundwater", "subsurface shale", "produced water", "geologic/produced water"}
_SOIL_MEDIA = {"soil", "cryoconite", "glacier", "ice water", "permafrost"}
_SEDIMENT_MEDIA = {"sediment", "mud/sediment"}
_BUILT_MEDIA = {"built-environment water", "drinking/distribution water", "built environment surface", "dust"}
_WATER_MEDIA = {"water", "environmental water", "water column", "saline/brine water", "chemically distinct water", "drainage/runoff water"}


def _text(row: Mapping[str, Any], *columns: str) -> str:
    values = (str(row.get(column) or "").strip() for column in columns)
    return " ; ".join(re.sub(r"[_\s]+", " ", value.lower()) for value in values if value.lower() not in _MISSING)


def host_kind(row: Mapping[str, Any]) -> str:
    """human, animal, plant, other or an empty string when the host is not known."""
    host = str(row.get("Host_SD") or "").strip()
    if not host or host == "Eukaryota" or (not row.get("Host_TaxID") and _NOT_A_HOST_NAME.search(host)):
        return ""
    if host.startswith("Homo sapiens"):
        return "human"
    phylum = str(row.get("Host_Phylum") or "").strip()
    if host == "Viridiplantae" and re.search(r"\b(?:\w*algae?|seaweeds?|kelps?)\b", _text(row, "Host")):
        return "other"
    if phylum == "Streptophyta" or host == "Viridiplantae":
        return "plant"
    if phylum in _ANIMAL_PHYLA:
        return "animal"
    if phylum or (row.get("Host_TaxID") and row.get("Host_Superkingdom") and host != "Metazoa") or _OTHER_HOST_NAMES.search(host) or row.get("Host_Class") == "Phaeophyceae":
        return "other"
    return "animal"


_SAYS_NOTHING = re.compile(
    r"^(?:'?miss?ing'?|unko?n?w?o?n\w*|undefined?|homo sapiens|humans?|cellular organisms.*|bacteri(?:a|al|um)|clostridia|reservoir|invasive status|urine|blood|f(?:a)?ecal|stool|wound|"
    r"clinical or host[- ]associated.*|clinical (?:human )?(?:sample|isolate)s?|human clinical sample|late pregnancy|pregnan\w*|sample|isolate)$"
)


def human_status(row: Mapping[str, Any]) -> str:
    """Clinical only with evidence of illness, non-clinical only with evidence of health or carriage."""
    disease = str(row.get("Host_Disease_SD") or "").strip()
    health = str(row.get("Host_Health_State_SD") or "").strip()
    submitted = _text(row, "Host Disease", "BioSample Host Disease")
    if disease == "bacteriuria" and _HUMAN_HEALTHY.search(submitted):
        return HUMAN_NON_CLINICAL
    if (disease and disease != "healthy/no disease reported") or health == "diseased":
        return HUMAN_CLINICAL
    text = _text(row, "Isolation Source", "Sample Type", "Isolation Site", "Host Health State", "BioSample Host Health State", "BioSample Disease State", "Host_Colonization_Status_SD")
    # "Ankylosing spondylitis patient" was written as the environment.
    text += "".join(f" ; {match}" for match in re.findall(r"\bpatients?\b", _text(row, "Environment (Broad Scale)", "Environment (Local Scale)"))[:1])
    if disease == "healthy/no disease reported" or health == "healthy" or re.search(r"\b(?:no (?:known |apparent )?disease|disease[- ]free|non[- ]?clinical|(?:not|non)[- ]?diseased)\b", submitted) or _HUMAN_HEALTHY.search(f"{submitted} ; {text}"):
        return HUMAN_NON_CLINICAL
    if re.search(r"[a-z]{3}", submitted) and not _NOT_A_DISEASE.search(submitted) and not _SAYS_NOTHING.match(submitted):
        return HUMAN_CLINICAL
    stated = _NEGATED.sub(" ", text)
    if _CLINICAL_WORDS.search(stated) or _HUMAN_CLINICAL.search(stated):
        return HUMAN_CLINICAL
    # What the specimen suggests holds for a cultured isolate, not for a metagenome.
    if not _METAGENOME.search(_text(row, "Sample Type", "Isolation Source", "BioSample Title", "BioSample Description")) and (
        str(row.get("Sample_Type_SD") or "") in _CLINICAL_SPECIMENS or _text(row, "Isolation Source") in _CLINICAL_SPECIMENS or str(row.get("Isolation_Site_SD") or "") in _CLINICAL_SITES
    ):
        return HUMAN_CLINICAL
    return HUMAN_NOT_STATED


def environment_label(row: Mapping[str, Any]) -> str:
    """The setting of an environmental sample, from the submitted source first and the environment fields next."""
    source = _text(row, "Isolation Source")
    fields = _text(row, "Environment (Broad Scale)", "Environment (Local Scale)", "Environment Medium")
    text = f"{source} ; {fields}"
    medium = str(row.get("Environment_Medium_SD") or "").strip()
    broad = str(row.get("Environment_Broad_Scale_SD") or "").strip()
    if broad == "marine environment" and _text(row, "Environment (Broad Scale)") == "algae metagenome":
        broad = ""
    if medium == "laboratory" or (broad == "laboratory environment" and not medium):
        return ENGINEERED if _REACTOR_TEXT.search(source) else LABORATORY
    if "kefir" in source:
        return "fermented food/beverage"
    if _HEALTHCARE_TEXT.search(source):
        return "healthcare-associated environment"
    if _FOOD_PLANT_TEXT.search(source):
        return FOOD_PROCESSING
    if "mine drainage" in source:
        return GEOLOGIC
    if _SOIL_TEXT.search(source) and re.search(r"\bsoils?\b.*\b(?:near|beside|adjacent|around)\b", source):
        return SOIL
    ifsac = _text(row, "Host Disease", "Submitted IFSAC Category")
    if "factory/production facility" in ifsac and "environmental-water" not in ifsac:
        return FOOD_PROCESSING
    if medium in _WASTE_MEDIA or _WASTE_TEXT.search(source) or (broad == "wastewater/sewage" and not _REACTOR_TEXT.search(source)):
        return WASTE
    if _REACTOR_TEXT.search(source):
        return ENGINEERED
    if medium == "manure":
        return AGRICULTURAL
    if medium in _BUILT_MEDIA or _BUILT_TEXT.search(source):
        return BUILT
    if medium in _GROUND_MEDIA or (_GROUND_TEXT.search(source) and not _MARINE_TEXT.search(source) and not _GEOLOGIC_TEXT.search(source)):
        return GROUND
    # The source text outranks the environment fields, which are often filled for a whole project.
    for named in (source, fields):
        if _GEOLOGIC_TEXT.search(named) and not _MARINE_TEXT.search(source):
            return GEOLOGIC
        if _MARINE_TEXT.search(named) and not (named is source and _FRESH_TEXT.search(source) and broad == "freshwater environment"):
            return MARINE
        if _FRESH_TEXT.search(named):
            return FRESH
        if _SOIL_TEXT.search(named):
            return SOIL
    if medium in _SOIL_MEDIA:
        return SOIL
    if medium in _MARINE_MEDIA or broad in {"marine environment", "estuarine environment"}:
        return MARINE
    if medium in _FRESH_MEDIA or broad == "freshwater environment":
        return FRESH
    if broad in {"geologic/extreme environment", "geothermal environment"}:
        return GEOLOGIC
    if medium in _SEDIMENT_MEDIA:
        return SEDIMENT
    if medium == "air":
        return AIR
    if medium in _WATER_MEDIA or re.search(r"\baquatic\b|\bballast\b", source):
        return WATER
    if broad == "terrestrial environment":
        return SOIL
    if broad in {"built environment", "built/urban environment", "air/built environment"}:
        return BUILT
    if broad == "agricultural environment" or _FARM_TEXT.search(source):
        return AGRICULTURAL
    if broad == "food-associated environment":
        return FOOD_PROCESSING
    if _HEALTHCARE_TEXT.search(fields):
        return "healthcare-associated environment"
    if _GROUND_TEXT.search(fields):
        return GROUND
    return ENVIRONMENT


def named_host(row: Mapping[str, Any]) -> str:
    """Human or animal when the submitted text names one kind only, for records without a standardized host."""
    text = _text(row, "Isolation Source", "Host", "Environment (Broad Scale)", "Environment (Local Scale)", "Environment Medium")
    human, animal = bool(_NAMED_HUMAN.search(text)), bool(_NAMED_ANIMAL.search(text))
    return "" if human == animal else "human" if human else "animal"


_ORGAN_TEXT = re.compile(r"\b(?:cloaca\w*|guts?|intestin\w*|c(?:a)?ec(?:a|al|um)|f(?:a)?eces|fa?ecal|lungs?|pyloric)\b")
_SOLD_AS_FOOD = re.compile(r"\b(?:retail|foods?|meats?|treats?|sausages?|salted|frozen|dried|dehydrated|sticks?|minis|salad|offal|kimchi|cooked|raw|product|fillets?|spoilage)\b")
_CROP_FARM = re.compile(r"\b(?:farms?|fields?)\b")
_PIG = re.compile(r"\b(?:pigs?|swine|hogs?|pork|porcine)\b")
_CATTLE = re.compile(r"\b(?:bovine|cattle|beef|cows?|calf|calves|veal|steers?|heifers?)\b")
_BIRD = re.compile(r"\b(?:chickens?|broilers?|poultry|turkeys?|avian|ducks?)\b")


def correct_food_label(row: Mapping[str, Any], label: str, raw: str, kind: str) -> tuple[str, str]:
    """Food rules match on the animal or crop name, so "chicken gut" was meat and every carcass swab was chicken."""
    if "carcass" in raw and label == "poultry meat/product":
        if _BIRD.search(raw) or row.get("Host_Class") == "Aves":
            return label, ""
        if _PIG.search(raw) or row.get("Host_Genus") == "Sus":
            return "pork/meat product", "food_label_corrected"
        if _CATTLE.search(raw) or row.get("Host_Genus") == "Bos":
            return "beef/meat product", "food_label_corrected"
        # Bone-eating worms on a whale carcass are not meat.
        if kind == "animal" and row.get("Host_Class") not in {"", None, "Mammalia"}:
            return ANIMAL, "food_label_corrected"
        return "meat product", "food_label_corrected"
    if _SOLD_AS_FOOD.search(raw):
        return label, ""
    if _ORGAN_TEXT.search(raw):
        if named_host(row) == "human" or kind == "human" or re.search(r"\bdonor\b", raw):
            return human_status(row), "food_label_corrected"
        return ANIMAL_CLINICAL if _CLINICAL_WORDS.search(_NEGATED.sub(" ", raw)) else ANIMAL, "food_label_corrected"
    if _CROP_FARM.search(raw) and not re.search(r"\b(?:raised|fresh)\b", raw):
        return AGRICULTURAL, "food_label_corrected"
    return label, ""


# Found in the last check before release: small groups where one word outranked the rest of the text.
_HUMAN_SPECIMEN = re.compile(r"\b(?:stools?|f(?:a)?eces|ileostomy|cervico ?vaginal|vaginal lavage|bronchoalveolar|patient f(?:a)?eces)\b")
_HUMAN_ILLNESS = re.compile(r"\b(?:burns?|tumou?rs?|cancers?|carcinoma|decubitus|necro(?:tic|sis|tizing)|gangrene|conjunctivitis|meningitis|prosthetic|trauma)\b")
_CELL_MODEL = re.compile(r"\b(?:organoids?|cell lines?|cells?|mouse|mice|healthy|controls?)\b")
_MINERAL_NODULE = re.compile(r"\b(?:ferromanganese|manganese|polymetallic)\b.*\bnodules?\b")
# "Farm" alone stays blank, as decided earlier.
_FARM_BUILDING = re.compile(r"^(?:cleaned )?(?:chicken|poultry|broiler|swine|pig|hen|turkey|duck)(?: production)? (?:house|barn|coop)(?: (?:front|middle|back|swab|litter))?$")
_DISEASED_ANIMAL = re.compile(r"\b(?:carcass|livers?|hearts?|spleens?|kidneys?|lungs?|brains?|farming|salmon|trout|fish|mastitis|endocarditis|diseased)\b")
_RETAIL = re.compile(r"\b(?:chilled|breast|drumsticks?|wings?|fried|raw|fresh)\b")


_VESSEL = re.compile(r"\b(?:bio)?reactors?\b")
_NAMED_FOOD = (
    (re.compile(r"\bmeat (?:and |& )?bone meal\b"), "animal feed"),
    (re.compile(r"\bpork chops?\b"), "pork/meat product"),
    (re.compile(r"\bcheese\b(?!.*\b(?:whey|swab|sponge|plant|facility|manufacturer|environment\w*)\b)(?<!swab)"), "dairy food"),
)
_PEN_SURFACE = re.compile(r"\bpen surfaces?\b|\babattoir\b.*\b(?:wall|floor|surface)s?\b")
_BARE_SPECIMEN = re.compile(r"^(?:urine|blood|sputum|abscess|pus|stools?|f(?:a)?eces)$")


def correct_contradiction(row: Mapping[str, Any], label: str, raw: str, kind: str) -> tuple[str, str]:
    """Groups found by comparing every submitted text with its category (24 December 2026 review)."""
    category = CATEGORY_BY_LABEL.get(label, "")
    environmental = category in {"Natural environment", "Wastewater and engineered", "Environment type not stated"}
    if _VESSEL.search(raw) and not kind and (label == COMBINED or (label == FOOD_PROCESSING and re.search(r"\b(?:anammox|nitritation)\b", raw))):
        return ENGINEERED, "environment_split"
    if label == "healthcare facility" and not raw and "hospital" in _text(row, "Host Disease") and kind:
        return (human_status(row) if kind == "human" else ANIMAL_CLINICAL), "clinical_evidence_split"
    if label == "culture" and kind:
        # "Broth" and "isolated organism" name a laboratory step.
        return "", "host_is_the_source"
    if environmental and kind and not raw:
        # Only the environment fields named this place; the source of the isolate is the host.
        return "", "host_is_the_source"
    if environmental and kind and (row.get("Source_Text_Field") or raw == str(row.get("Host_SD") or "").lower()):
        return _host_material(row, kind), "host_type_split"
    if label in {MARINE, FRESH, ENVIRONMENT} and re.fullmatch(r"(?:\w+ )?(?:seaweeds?|macroalgae?|kelps?)", raw):
        return OTHER_HOST, "host_type_split"
    if environmental and kind == "other" and re.search(r"\b(?:blades?|thall(?:us|i)|tissue)\b", raw) and not _SURROUNDINGS.search(raw):
        return OTHER_HOST, "host_type_split"
    if category == "Natural environment" and kind and re.fullmatch(rf"(?:\w+ ){{0,2}}{_MATERIAL.pattern}(?: \w+)?", raw) and not _SURROUNDINGS.search(raw) and not _NOT_THE_HOST.search(raw):
        return _host_material(row, kind), "host_type_split"
    if label == ANIMAL_CLINICAL and raw == "liquor" and "rumen" in _text(row, "Environment Medium", "Environment (Broad Scale)"):
        return ANIMAL, "host_type_split"
    if label in {"", COMBINED, ANIMAL, PLANT} and "environmental" not in raw and "swab" not in raw:
        for pattern, food in _NAMED_FOOD:
            if pattern.search(raw):
                return food, "food_label_corrected"
    # The genus Panda is a plant; "red panda feces" is not.
    if label == PLANT and (kind == "animal" or re.search(r"\bpanda\b", raw)) and re.search(r"\b(?:guts?|f(?:a)?eces|hide|lungs?)\b", raw):
        return ANIMAL, "host_type_split"
    if category == "Food" and "carcass" in raw and re.search(r"\bsediments?\b", raw):
        return MARINE if _MARINE_TEXT.search(_text(row, "Isolation Source", "Environment (Broad Scale)")) or "whale" in raw else ENVIRONMENT, "environment_split"
    if label == MARINE and kind == "animal" and row.get("Host_Phylum") in {"Porifera", "Cnidaria"} and not re.search(r"\b(?:\w*water|sediments?)\b", raw) and (
        re.search(r"\b(?:sponges?|corals?)\b", raw)
    ):
        return ANIMAL, "host_type_split"
    if label == ANIMAL and (re.search(r"\b(?:boot|drag|overshoes?|litter)\b", raw) or (raw.startswith("environmental") and "manure" in _text(row, "Environment Medium"))):
        return AGRICULTURAL, "environment_split"
    if label == GROUND and re.search(r"\bsub ?seafloor\b|\bmarine sediment\b", _text(row, "Isolation Source", "Environment (Local Scale)", "Environment Medium")):
        return MARINE, "environment_split"
    if label == ANIMAL and _PEN_SURFACE.search(raw):
        return FOOD_PROCESSING if "abattoir" in raw else AGRICULTURAL, "environment_split"
    if environmental and _BARE_SPECIMEN.match(raw) and re.match(r"urine|blood|sputum|abscess|pus", raw):
        return (human_status(row) if kind == "human" else ANIMAL if kind == "animal" else COMBINED), "clinical_evidence_split"
    return label, ""


def correct_rare_label(row: Mapping[str, Any], label: str, raw: str, kind: str) -> tuple[str, str]:
    category = CATEGORY_BY_LABEL.get(label, "")
    if not label:
        return (AGRICULTURAL, "environment_split") if not kind and _FARM_BUILDING.match(raw) else ("", "")
    if kind == "human" and category in {"Natural environment", "Wastewater and engineered", "Laboratory", "Environment type not stated"} and (
        _HUMAN_SPECIMEN.search(raw) and not _SURROUNDINGS.search(re.sub(r"\brice[- ]water\b", " ", raw))
    ):
        return human_status(row), "clinical_evidence_split"
    # "Feces little river basin raccoon" is an animal sample, not a river.
    if kind == "animal" and category == "Natural environment" and re.search(r"\bf(?:a)?ec(?:es|al)\b", raw) and not _SURROUNDINGS.search(raw):
        return ANIMAL, "host_type_split"
    if kind == "animal" and label == AGRICULTURAL and re.search(r"\b(?:cloaca\w*|rectal|f(?:a)?eces|f(?:a)?ecal)\b", raw) and not _SURROUNDINGS.search(raw):
        return ANIMAL, "host_type_split"
    if label == HUMAN_NOT_STATED and _HUMAN_ILLNESS.search(_NEGATED.sub(" ", raw)) and not _CELL_MODEL.search(raw):
        return HUMAN_CLINICAL, "clinical_evidence_split"
    if label == PLANT and _MINERAL_NODULE.search(raw):
        return MARINE, "environment_split"
    if label == ENVIRONMENT and kind == "plant" and re.search(r"\brhizo(?:plane|sphere)\b", raw):
        return PLANT, "host_type_split"
    if label == "healthcare-associated environment" and re.search(r"\bnon[- ]hospital\b", raw) and _WASTE_TEXT.search(raw):
        return WASTE, "environment_split"
    if category == "Food" and kind == "animal" and _DISEASED_ANIMAL.search(raw) and not _SOLD_AS_FOOD.search(raw) and not _RETAIL.search(raw):
        disease = _text(row, "Host Disease")
        if re.search(r"[a-z]{4}", disease) and not _NOT_A_DISEASE.search(disease) and "food" not in disease:
            return ANIMAL_CLINICAL, "food_label_corrected"
    return label, ""


# Found in the accuracy check of version 3 (docs/LABEL_ACCURACY_RESULTS.md).
_DAIRY = re.compile(r"\b(?:milk powder|(?:dry|dried|powdered|skim(?:med)?|pasteuri[sz]ed|whole|condensed|evaporated) milk|milk and dairy|dairy products?|pasteuri[sz]ed liquid milk)\b")
_READY = re.compile(r"\b(?:ready[- ]to[- ]eat|rte)\b")
_CHICKEN_PART = re.compile(r"\b(?:thighs?|drumsticks?|gizzards?|breasts?|wings?)\b")
_FEED = re.compile(r"\b(?:(?:blood|bone|feather|fish|meat) meals?|(?:dog|cat|pet) (?:treats?|chews?|foods?)|(?:treats?|chews?) (?:for )?(?:dog|cat|pet)s?|pig ears?|bully sticks?|raw ?hides?)\b")
_NOT_FOOD_ITSELF = re.compile(r"\b(?:environment\w*|swabs?|sponges?|drains?|floors?|surfaces?|equipment|facility|water|caecal|cecal|carcass)\b|^animal[- ]|veterinary")
_ALGA = re.compile(r"\b(?:(?:fresh ?water|marine|green|red|brown|unicellular) )?(?:micro|macro)?-?alga\b")


def correct_measured(row: Mapping[str, Any], label: str, raw: str, kind: str) -> tuple[str, str]:
    category = CATEGORY_BY_LABEL.get(label, "")
    source_type = _clean(row.get("Submitted Source Type"))
    ifsac = _clean(row.get("Submitted IFSAC Category"))
    if label == ANIMAL:
        disease = str(row.get("Host_Disease_SD") or "")
        if (disease and disease != "healthy/no disease reported") or row.get("Host_Health_State_SD") == "diseased":
            return ANIMAL_CLINICAL, "clinical_evidence_split"
    if label == SOIL and "mangrove" in _text(row, "Isolation Source", "Environment (Broad Scale)", "Environment (Local Scale)", "Environment Medium"):
        return MARINE, "environment_split"
    if label in {ENVIRONMENT, COMBINED, ANIMAL} and re.fullmatch(r"(?:animal |horse |cattle |cow |bovine |swine |pig |chicken |poultry |fish |sheep |goat |turkey )?feeds?", raw):
        return "animal feed", "food_label_corrected"
    if label == COMBINED and not kind and re.search(r"\bfracture fluids?\b", raw):
        return GROUND, "environment_split"
    if label in {FRESH, MARINE} and _ALGA.search(raw) and not re.search(r"\b(?:water from|bloom|mats?|ponds?|culture|sediments?)\b", raw):
        return OTHER_HOST, "host_type_split"
    if category in {"Food", "Farm and food production"} and label != "food/food product":
        return label, ""
    said_food = source_type in {"food", "food/product"} and not _NOT_FOOD_ITSELF.search(raw) and "clinical" not in ifsac
    if category in {"Animal", "Plant", "Host type not stated", "Animal or animal food (not stated)", "Plant or plant food (not stated)", "Laboratory"}:
        fed = _FEED.search(raw)
        # A pig ear is a pet treat when it was collected as food, and otherwise part of a pig.
        if fed and (said_food or (label in {ANIMAL, COMBINED} and "farm" not in raw and not (fed.group().startswith("pig ear") and _clean(row.get("Host")) and not re.search(r"\b(?:treats?|chews?|pets?|dogs?)\b", raw)))):
            return "animal feed", "food_label_corrected"
        if (said_food or label == COMBINED) and _DAIRY.search(raw) and not re.search(r"\bplants?\b|\bfacilit|\bfactor|\btank\b", raw):
            return "dairy food", "food_label_corrected"
        if label == ANIMAL and _CHICKEN_PART.search(raw) and (row.get("Host_Class") == "Aves" or _BIRD.search(raw)) and not re.search(r"\b(?:swabs?|lesions?|abscess|blisters?|bone|necro\w*)\b", raw) and str(row.get("Host_Genus") or "Gallus") in _FOOD_ANIMALS:
            return ("turkey meat/product" if row.get("Host_Genus") == "Meleagris" or "turkey" in raw else "poultry meat/product"), "food_label_corrected"
        if said_food or (_READY.search(raw) and not _NOT_FOOD_ITSELF.search(raw)):
            if re.search(r"\bplant[- ]based\b", raw):
                return "food/food product", "food_label_corrected"
            named = ifsac_source(re.sub(r"\begg plants?\b", "eggplant", f"{raw} {ifsac}"), "food")
            if named in {"", "food/food product"}:
                named = "plant/produce food product" if label == PLANT or category.startswith("Plant") else "seafood/aquatic food product" if "gill" in raw or row.get("Host_Class") in {"Actinopteri", "Actinopterygii", "Bivalvia"} else "meat product" if re.search(r"\b(?:livers?|hearts?|kidneys?|gizzards?|hoof\w*|skins?|ham|franks?)\b", raw) else "food/food product"
            return named, "food_label_corrected"
    if label == "food/food product":
        text = f"{raw} ; {_text(row, 'Submitted Food Product', 'Environment (Local Scale)', 'Environment Medium')}"
        for pattern, food in _FOOD_KINDS:
            if pattern.search(text):
                return food, "food_label_corrected"
    return label, ""


_FOOD_KINDS = (
    (re.compile(r"\b(?:soy ?bean|bean|soy|chil[il]i) paste\b|\b(?:tempeh?|gochujang|doubanjiang|douchi|natto)\b|\bdistilled[- ]spirit|\bferment(?:ed|ing)\b"), "fermented food/beverage"),
    (re.compile(r"\b(?:franks|frankfurters?|hot ?dogs?|salami|bologna|sausages?)\b"), "meat product"),
    (re.compile(r"\b(?:perilla|lettuce|spinach|vegetables?|fruits?|herbs?|leafy greens?)\b(?!.*\b(?:chicken|beef|pork|meat|fish)\b)"), "plant/produce food product"),
)


def refine_label(row: Mapping[str, Any]) -> tuple[str, str]:
    """The final label and the method, or an unchanged label with an empty method."""
    label, method = _refine_label(row)
    raw, kind = _text(row, "Isolation Source"), host_kind(row)
    for correct in (correct_rare_label, correct_contradiction, correct_measured):
        corrected, reason = correct(row, label, raw, kind)
        if reason and corrected != label:
            label, method = corrected, reason
    return label, method


def _refine_label(row: Mapping[str, Any]) -> tuple[str, str]:
    """The final label and the method, or an unchanged label with an empty method."""
    source = str(row.get("Isolation_Source_SD") or "").strip()
    raw = _text(row, "Isolation Source")
    kind = host_kind(row)
    if not source:
        if raw == "pathogen.cl" and kind == "human":
            return HUMAN_CLINICAL, "ncbi_clinical_package"
        return source, ""
    label = _MERGE.get(source, source)
    if CATEGORY_BY_LABEL.get(label) == "Food":
        corrected, method = correct_food_label(row, label, raw, kind)
        if method:
            return corrected, method
    if source == "core":
        label = _CORE_OF_FOOD.get(str(row.get("Sample_Type_SD") or ""), ENVIRONMENT)
    if source == "milk" or source in _NO_SOURCE:
        return "", "sample_material_router"
    if source == "healthcare facility" and _HOSPITAL_OBJECT.search(raw):
        return "healthcare-associated environment", "environment_split"
    if label == ENVIRONMENT:
        if _NOT_INFORMATIVE.match(raw):
            return "", "non_source_descriptor_router"
        if kind == "animal" and _ANIMAL_PART.search(raw) and not _SURROUNDINGS.search(raw):
            return ANIMAL, "host_type_split"
        if kind == "human" and _HUMAN_PART.search(raw) and not _SURROUNDINGS.search(raw):
            return human_status(row), "clinical_evidence_split"
        if kind == "human" and raw == "clinical laboratory":
            return HUMAN_CLINICAL, "clinical_evidence_split"
        label = environment_label(row)
        return label, "environment_split" if label != source else ""
    if label in {COMBINED, HOST_ASSOCIATED}:
        sample_type = str(row.get("Sample_Type_SD") or "").strip()
        if kind != "human" and sample_type in _FOOD_BY_SAMPLE_TYPE:
            return _FOOD_BY_SAMPLE_TYPE[sample_type], "sample_type_names_source"
        if kind == "human":
            return human_status(row), "clinical_evidence_split"
        if kind == "animal":
            health = str(row.get("Host_Health_State_SD") or "")
            clinical = label == COMBINED or (source == "host-associated context" and (health == "diseased" or bool(_CLINICAL_WORDS.search(_NEGATED.sub(" ", raw)))))
            return ANIMAL_CLINICAL if clinical else ANIMAL, "clinical_evidence_split"
        if kind == "plant":
            return PLANT, "host_type_split"
        if kind == "other":
            return OTHER_HOST, "host_type_split"
        if _POULTRY_CUT.search(raw):
            return "poultry meat/product", "sample_type_names_source"
        if sample_type.startswith(_PLACE_SAMPLE_TYPES):
            place = environment_label(row)
            if place != ENVIRONMENT:
                return place, "sample_type_names_source"
        if sample_type in _SOURCE_BY_SAMPLE_TYPE:
            return _SOURCE_BY_SAMPLE_TYPE[sample_type], "sample_type_names_source"
        if sample_type.startswith(_PLACE_SAMPLE_TYPES):
            return ENVIRONMENT, "sample_type_names_source"
        if str(row.get("Isolation_Site_SD") or "") in {"leaf tissue", "plant root/rhizosphere"}:
            return PLANT, "host_type_split"
        informative = _SPECIMEN_TEXT.search(raw) or _HOST_TEXT.search(raw) or row.get("Isolation_Site_SD")
        if _SWABBED_OBJECT.search(raw) or (not informative and not _OTHER_HOST_TEXT.search(raw) and not _ANIMAL_TEXT.search(raw) and (row.get("Environment_Medium_SD") or row.get("Environment_Broad_Scale_SD"))):
            place = environment_label(row)
            if place != ENVIRONMENT or _SWABBED_OBJECT.search(raw):
                return place, "environment_split"
        named = raw or _text(row, "Host")
        if _OTHER_HOST_TEXT.search(named):
            return OTHER_HOST, "host_type_split"
        if label == HOST_ASSOCIATED and _ANIMAL_TEXT.search(named):
            return ANIMAL, "host_type_split"
        # Sample types such as "cold seep" were read as host material.
        if not row.get("Isolation_Site_SD") and re.search(r"\b(?:hydrothermal|cold seeps?)\b", named):
            return environment_label(row), "environment_split"
        # No standardized host, but the text can still name one ("pig feces", "mouse gut").
        named_kind = named_host(row)
        if named_kind == "human":
            return human_status(row), "clinical_evidence_split"
        if named_kind == "animal":
            return ANIMAL_CLINICAL if _CLINICAL_WORDS.search(_NEGATED.sub(" ", raw)) else ANIMAL, "clinical_evidence_split"
        label = COMBINED
    if label == PLANT and not kind and _FACTORY_PLANT.search(raw) and not _PLANT_PART.search(raw):
        return environment_label(row), "environment_split"
    return label, "merged_label" if label != source else ""


def _host_material(row: Mapping[str, Any], kind: str) -> str:
    return {"human": human_status(row), "animal": ANIMAL, "plant": PLANT, "other": OTHER_HOST}.get(kind, COMBINED)


# One word that names two different things, such as an ear canal and an irrigation canal; decided earlier to stay blank.
_AMBIGUOUS = re.compile(r"^(?:canal|livestock|poultry|core|surface|pool|well|farm|bay|spring|gulf)$")
_RETAIL_PLACE = re.compile(r"\b(?:retail|deli|supermarkets?|grocery|wholesale|(?:wet|live|food|fish|meat|farmers?) markets?|commercial kitchen|food producing|food production|food industry|milk filter)\b")
_FOOD_TEXT = (
    (re.compile(r"\b(?:raw|pasteuri[sz]ed|bulk tank|uht|tank|skim|powdered|2% fat|whole|dairy)(?: \w+)?[- ]milk\b|\bbulk milk tank\b|\b(?:cheese|yogh?urt|kurut|butter|ice cream)\b|^cream$"), "dairy food"),
    (re.compile(r"\b(?:natto|doenjang|kimchi|sourdough|vinegar|wine|beer|pickles?|pickled|sauerkraut|miso|soy sauce|kombucha|daqu|baijiu|fermented|starter culture)\b"), "fermented food/beverage"),
    (re.compile(r"^(?:leafy greens?|salad|spices?)$"), "plant/produce food product"),
    (re.compile(r"\b(?:sheep|goat|lamb|camel|horse) meat\b|\bmashed product\b"), "meat product"),
)


def _setting_of(row: Mapping[str, Any], text: str) -> str:
    """The setting named by one submitted text, or an empty string."""
    for pattern, label in _FOOD_TEXT:
        if pattern.search(text):
            return label
    if _SOLD_AS_FOOD.search(text) and not _FOOD_PLANT_TEXT.search(text) and not _SWABBED_OBJECT.search(text) and (label := ifsac_source(text, "food")) not in {"", "food/food product"}:
        return label
    if _RETAIL_PLACE.search(text):
        return FOOD_PROCESSING
    if _MATERIAL.search(text) and not _SURROUNDINGS.search(text) and not _NOT_THE_HOST.search(text):
        return ""
    if re.search(r"\b(?:fish|trout|salmon|crabs?|shrimps?|prawns?|snails?|oysters?|mussels?|clams?)\b", text) and not _SURROUNDINGS.search(text):
        return ""
    if re.search(r"\burban\b|\bspacecraft\b", text) and not _WASTE_TEXT.search(text) and not re.search(r"\bsoils?\b|\bwater\b|\briver\b", text):
        return BUILT
    medium = "sediment" if re.search(r"\b(?:sediments?|mud)\b", text) else "water" if re.search(r"\b(?:water|aquatic)\b", text) else ""
    place = environment_label({**row, "Isolation Source": text, "Environment_Medium_SD": row.get("Environment_Medium_SD") or medium})
    if place == AGRICULTURAL and not re.search(r"\b(?:farm\w*|barns?|litter|hatchery|manure|slurry|troughs?|swabs?|feedlots?|houses?|pens?|aquaculture|fields?|coops?)\b", text):
        # "Broiler" names the bird, not the farm.
        return ""
    return "" if place == ENVIRONMENT else place


def evidence_label(row: Mapping[str, Any]) -> tuple[str, str]:
    """A label from the other submitted fields, for a genome whose isolation source gave none."""
    kind, source_type = host_kind(row), _clean(row.get("Submitted Source Type"))
    raw, host = _text(row, "Isolation Source"), _text(row, "Host") if not kind else ""
    label = "" if "food-farm_env" in str(row.get("Submitted Package") or "") else ifsac_source(_clean(row.get("Submitted IFSAC Category")), source_type)
    if label:
        return label, "submitted_ifsac_category"
    if source_type == "food" and (label := ifsac_source(raw, "food")):
        return label, "submitted_source_type"
    if "food-farm_env" in str(row.get("Submitted Package") or ""):
        return AGRICULTURAL, "ncbi_package"
    if source_type in {"food", "food/product", "animal feed"}:
        return "animal feed" if "feed" in source_type else "food/food product", "submitted_source_type"
    # Words in the isolation source or host that no rule knew as a whole, such as "saltern" or "drinking water pipe 3".
    for text in (raw, host):
        if not text or _AMBIGUOUS.match(text):
            continue
        label = _setting_of({}, text)
        # The place where a known host was sampled, such as "Kiel Fjord" for a pipefish, is not the source.
        if label and (not kind or CATEGORY_BY_LABEL.get(label) == "Food"):
            return label, "source_text"
        if (_MATERIAL.search(text) or (kind and _ANIMAL_PART.search(text))) and (kind == "human" or not re.search(r"\bmilk\b", text)) and not _SURROUNDINGS.search(text) and not _NOT_THE_HOST.search(text):
            return _host_material(row, kind), "source_text"
        if re.search(r"\b(?:alga|algae|lichens?|seaweeds?)\b", text) and not kind and not _SURROUNDINGS.search(text):
            return OTHER_HOST, "source_text"
    if host and (_ANIMAL_TEXT.search(host) or re.search(r"\b(?:shrimps?|prawns?|pets?|zooplankton)\b", host)):
        return ANIMAL, "host_text"
    if host and _OTHER_HOST_TEXT.search(host):
        return OTHER_HOST, "host_text"
    fields = environment_texts(row)
    if any(re.fullmatch(r"foods?(?: source| product| biome| sample)?|foodstuffs?|ready-to-eat foods?", text) for _, text in fields):
        named = ifsac_source(" ".join(text for _, text in fields), "food")
        return named or "food/food product", evidence_method(fields[0][0])
    metagenome = _clean(row.get("Submitted Metagenome Source"))
    if not kind and re.fullmatch(r"(?:marine )?(?:alga\w*|seaweed|lichen|ciliate|diatom|dinoflagellate|fungus) metagenome", metagenome):
        return OTHER_HOST, evidence_method("Submitted Metagenome Source")
    if not kind and re.fullmatch(r"(?:insect|fish|coral|sponge|termite|bee|beetle|mosquito|tick|nematode|mollusc|invertebrate|bird|mammal|crustacean|shrimp|oyster|mussel)s?(?: gut)? metagenome", metagenome):
        return ANIMAL, evidence_method("Submitted Metagenome Source")
    for column, text in fields:
        method = evidence_method(column)
        surroundings = _NOT_THE_HOST.search(text)
        if _MATERIAL.search(text) and not surroundings:
            return _host_material(row, kind), method
        if _PLANT_WORDS.search(text) and not _FACTORY_PLANT.search(text) and (not surroundings or "rhizosphere" in text):
            return PLANT, method
        # A person or animal sampled in "terrestrial biome" is not a soil sample.
        if kind:
            continue
        place = _setting_of(row, text)
        if place:
            return place, method
        if _HOST_WORDS.search(text):
            # ENVO's "animal part or small animal" is also used for people.
            return COMBINED if re.search(r"\bhost|animal part", text) else ANIMAL, method
    if source_type == "environmental" and not kind:
        return ENVIRONMENT, "submitted_source_type"
    food_package = re.search(r"\.(food-human_foods|food-animal|food-prod_facility|agriculture)\b", str(row.get("Submitted Package") or ""))
    if food_package:
        return {"food-human_foods": "food/food product", "food-animal": "animal feed", "food-prod_facility": FOOD_PROCESSING, "agriculture": AGRICULTURAL}[food_package[1]], "ncbi_package"
    return "", ""


_NEVER_FOOD_ORDERS = {
    "Rodentia", "Chiroptera", "Carnivora", "Primates", "Eulipotyphla", "Diptera", "Siphonaptera", "Ixodida", "Phthiraptera", "Strigiformes", "Falconiformes", "Accipitriformes",
    "Psittaciformes", "Charadriiformes", "Passeriformes", "Pelecaniformes", "Suliformes", "Ciconiiformes", "Squamata", "Testudines", "Proboscidea",
}
_LIVING_ANIMAL = re.compile(
    r"^(?:wild|feral|diseased|healthy|clinically healthy|sick|dead|zoo[- ]kept|carrier|laying|breeder)\b|\b(?:feathers?|embryos?|droppings?|pups?|live wild|breeders?|flocks?|"
    r"with colibacillosis|population|sow|calf colony)\b"
)


def source_category(row: Mapping[str, Any]) -> tuple[str, str]:
    """Broad category and the evidence it rests on."""
    label = str(row.get("Isolation_Source_SD") or "").strip()
    kind = host_kind(row)
    if label:
        # A hospital is where the person was sampled; the source of the isolate is the person.
        if label == "healthcare facility" and kind == "human":
            return "Human", "host"
        method = str(row.get("Isolation_Source_SD_Method") or "")
        if not method.startswith(("submitted_", "host_text", "ncbi_package")):
            method = evidence_method(str(row["Source_Text_Field"])) if row.get("Source_Text_Field") else "isolation_source"
        return CATEGORY_BY_LABEL.get(label, ""), method
    if not kind:
        if _clean(row.get("Submitted Source Type")) == "animal":
            return "Animal", "submitted_source_type"
        category = package_category(row.get("Submitted Package"))
        return (category, "ncbi_package") if category else ("", "missing")
    category = {"human": "Human", "animal": "Animal", "plant": "Plant", "other": "Other host (alga, fungus, protist)"}[kind]
    if _text(row, "Host") or kind == "human":
        return category, "host_only"
    if kind == "animal" and (row.get("Host_Order") in _NEVER_FOOD_ORDERS or _LIVING_ANIMAL.search(_text(row, "Isolation Source"))):
        return category, "host_only"
    # The host was read from Isolation Source, so "chicken" or "cucumber" may be food.
    if kind == "plant" or row.get("Host_Genus") in _FOOD_ANIMALS or (row.get("Host_Class") in _FOOD_CLASSES and not row.get("Host_Genus")) or (
        row.get("Host_Class") in _FOOD_CLASSES - {"Aves", "Mammalia"}
    ):
        return "", "animal_or_food_not_stated"
    return category, "host_only"


def finalize_environment_medium(row: dict[str, Any], *, broad: Any, ontology_ids: Mapping[str, str]) -> None:
    """"Fecal material" is a specimen, not an environmental material; "stream" is fresh water."""
    if str(row.get("Environment_Medium_SD") or "") not in {ENVIRONMENT, "environmental sample"}:
        return
    submitted = re.sub(r"\[?(?:envo|uberon)[:_ ]*\d+\]?", " ", _text(row, "Environment Medium")).strip()
    if _MATERIAL.search(submitted) and not _NOT_THE_HOST.search(submitted):
        _set(row, "Environment_Medium_SD", "", "host_specimen_is_not_a_medium", broad, ontology_ids)
    elif re.fullmatch(r"(?:streams?|rivers?|lakes?|ponds?|creeks?)(?: water)?", submitted):
        _set(row, "Environment_Medium_SD", "freshwater", "environment_split", broad, ontology_ids)


def categorize_source(row: dict[str, Any], *, broad: Any, ontology_ids: Mapping[str, str]) -> None:
    # A label found in the first round, such as a food, can need the checks of the second.
    for _ in range(2):
        label, method = refine_label(row)
        if method and label != str(row.get("Isolation_Source_SD") or "").strip():
            _set(row, "Isolation_Source_SD", label, method, lambda value: BROAD_BY_LABEL.get(value) or broad(value), ontology_ids)
            if method == "food_label_corrected":
                raw = _text(row, "Isolation Source")
                sample = {"poultry meat": "gut content" if re.search(r"\bguts?\b", raw) else "tissue", "chicken carcass": "carcass swab" if re.search(r"swab|spong|rins", raw) else "carcass", "beef": "tissue"}.get(str(row.get("Sample_Type_SD") or ""))
                if sample:
                    _set(row, "Sample_Type_SD", sample, method, broad, ontology_ids)
    if not str(row.get("Isolation_Source_SD") or "").strip():
        label, method = evidence_label(row)
        if label:
            _set(row, "Isolation_Source_SD", label, method, lambda value: BROAD_BY_LABEL.get(value) or broad(value), ontology_ids)
            label, method = correct_measured(row, label, _text(row, "Isolation Source"), host_kind(row))
            if method:
                _set(row, "Isolation_Source_SD", label, method, lambda value: BROAD_BY_LABEL.get(value) or broad(value), ontology_ids)
    row["Source_Category_SD"], row["Source_Category_SD_Method"] = source_category(row)
