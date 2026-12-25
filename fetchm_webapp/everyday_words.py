"""Words that mean one thing in a hospital or a kitchen and another in the text at hand.

"Cutting fluid" is no body fluid, a "milk powder plant" does not grow, a "rye ear" does not hear and "potato
rhizosphere" is not on sale. The groups were found by comparing the labels with the ones BacDive's curators gave the
same strains (docs/BACDIVE_CHECK.md), and then searched for in every submitted isolation source.

This is the last check of the label. It reads the submitted isolation source, the label and the host, so running it
twice changes nothing.
"""

from __future__ import annotations

import re
from typing import Any, Mapping

from source_category import (
    AGRICULTURAL, AIR, ANIMAL, ANIMAL_CLINICAL, ANIMAL_OR_FOOD, BUILT, CATEGORY_BY_LABEL, COMBINED, ENGINEERED, ENVIRONMENT, FOOD_PROCESSING, FRESH, GEOLOGIC, MARINE, OTHER_HOST, PLANT, PLANT_OR_FOOD, SOIL,
    WASTE, WATER, _MARINE_TEXT, _MINERAL_NODULE, _SOLD_AS_FOOD, _text, host_kind, human_status,
)
from submitted_record import is_missing

METHOD = "word_in_context"
HEALTHCARE = "healthcare-associated environment"
FERMENTED = "fermented food/beverage"
_NATURAL = "Natural environment"


def _rx(pattern: str) -> re.Pattern[str]:
    return re.compile(pattern)


# Fluids, vessels and factories.
_INDUSTRIAL_FLUID = _rx(r"\b(?:cutting|metal ?-?working|grinding|machining|milling)(?: \w+){0,3} fluids?\b|\bcoolants?\b(?! water)|\bindigo\b.*\bferment|\bferment\w*\b.*\bindigo\b|\bindigo(?: dye)? vat\b")
_OIL_FLUID = _rx(r"\b(?:oil|gas|petroleum) (?:reservoir|field|well)s?\b|\bproduction fluids?\b")
_VESSEL = _rx(r"\b(?:bio)?-?reactors?\b|\bbio-?gas\b|\bbio-?filters?\b|\banaerobic(?:ally)? digest\w*|\banaerobic digest\w*|\bdigesters?\b|\bferment[eo]rs? (?:fed|treating|inoculated)\b")
_KITCHEN_VESSEL = _rx(r"\b(?:kimchi|yogh?urt|beer|wine|cheese|cocoa|soy sauce|vinegar|baijiu|daqu|sourdough|gut model|simulator|in vitro|colon\w*|rumen\w*|f(?:a)?eces|f(?:a)?ecal)\b")
_WASTE_VESSEL = _rx(r"\bdigest\w*|\bbio-?gas\b|\bsludge\b|\bwaste ?-?waters?\b|\bsewage\b")
_ORGANIC_WASTE = _rx(r"\b(?:swine|cattle|pig|cow|food|kitchen|potato|starch|milk product|slaughterhouse) wastes?\b(?!-? ?water)|\bblack liquor\b|\b(?:pulp|paper) mills?\b")
_WASTE_FERMENTATION = _rx(r"\bwaste[- ]corn ferment")
_PIG_BEDDING = _rx(r"\bfermentation beds?\b")
_FOOD_FACTORY = _rx(r"\b(?:milk powder|powdered (?:infant|milk)(?: formula)?|infant formula|dairy|cheese|chocolate|sugar)(?: (?:manufacturing|production|producing|processing))? (?:plants?|factor(?:y|ies)|facilit(?:y|ies))\b")
_OTHER_FACTORY = _rx(
    r"\b(?:wood ?-?working|wood processing|oxygen[- ]producing|fuel ethanol(?: production)?|bio-?ethanol(?: production)?|oil production|chemical|paper|pulp|steel|textile|leather|tannery|dye\w*|metallurgical)(?: \w+)?"
    r" (?:plants?|mills?|factor(?:y|ies)|facilit(?:y|ies)|processing)\b")
_COOLING = _rx(r"\bcool(?:ing|ed) (?:tower|system|water)|\bair conditioning\b")

# Things people use, and the rooms they stand in.
_WASHROOM = _rx(r"\bshower ?-?(?:heads?|hoses?|drains?|curtains?|floors?)?\b|\btooth ?-?brush\w*(?: holders?)?")
_OBJECT_NOT_PATIENT = _rx(r"\b(?:sinks?|showers?|floors?|door ?handles?|counter ?tops?|bed ?rails?|p-?traps?)\b")
_PATIENT_MATERIAL = _rx(r"\b(?:f(?:a)?eces|f(?:a)?ecal|stools?|sputum|blood|urine|pus|wounds?|pelvic|mouth|oral|nasal|skin|sinks? into)\b")
_TREATMENT_ROOM = _rx(r"\btreatment room\b|\bultrasound gel\b")

# Plants, their parts and what is made from them.
_ORGAN = r"(?:roots?|stems?|leaf|leaves|shoots?|petioles?|twigs?|needles?|bark)"
_ORGAN_OF_PLANT = _rx(
    rf"^(?:environmental,? )?(?:surface[- ]?sterili[sz]ed )?(?!(?:near|around|adjacent|soils?|under|water|between|vicinity|sediments?|mud)\b)(?:(?!soils?\b|sediments?\b|water\b|near\b|around\b|between\b|from\b|of\b|and\b|under\b)[\w.-]+ ){{0,4}}"
    rf"{_ORGAN}(?: tissues?| surfaces?| samples?| endosphere| interior)?(?=$|[,;(]| (?:of|from|in|with|collected|during)\b)")
_NODULE = _rx(r"^(?!.*\bnodules? provinces?\b)(?!(?:rhizosphere |rhizospheric )?soils?\b)(?!.*\b(?:skin|lungs?|liver|lymph|thyroid|manganese|polymetallic|ferromanganese|udder|subcutaneous)\b).*\b(?:root ?-?)?nodules?\b")
_NOT_THE_ORGAN = _rx(r"\band (?:surrounding |rhizosphere |the )*(?:soil|rhizosphere)|\b(?:leaf|needle|bark) (?:litter|mou?ld|compost)|\bstem (?:soil|cells?)|\broots? (?:soil|zone soil$)|\bnodules? and soil|\bseedling substrate|\bbrain ?-?stem|\broot canals?|\bforest floor")
_ROOT_ZONE = _rx(r"\b(?:rhizo-?sph?er\w*|rhizophere|rhizoplane|phyllospher\w*|\w*phyllosphere|endospher\w*|exorhizosphere|ectorhizosphere|endorhizosphere|endophyt\w*)\b")
_CROP_PLANT = _rx(
    r"\b(?:potato|tomato|pepper|cucumber|strawberry|apple|pear|citrus|mango|grapevine|grape|soybean|corn|maize|wheat|rice|melon|squash|pumpkin|eggplant|peanut|cotton|tobacco)(?:es|s)? (?:plants? )?"
    r"(?:stems?|roots?|leaf|leaves|seedlings?|plants?|shoots?|vines?|canker)\b")
_CEREAL_EAR = _rx(r"\b(?:rye|wheat|barley|corn|maize|rice|sorghum|millet) (?:ears?|cobs?|spikes?|panicles?)\b")
_PALM_DRINK = _rx(r"\bpalm (?:wine|toddy|sap)\b|\btoddy\b")
_PALM_PLACE = _rx(r"\bpalm (?:groves?|plantations?|trees?|forests?)\b")
_ALGA = _rx(r"\b(?:sea ?weeds?|(?:micro|macro)?-?algae?l?|kelps?)\b")
_GREENERY = _rx(r"\b(?:trees?|plants?|grass(?:es)?|turfgrass|saps?|shrubs?|moss(?:es)?|ferns?)\b")
_SHORE = _rx(r"\b(?:sea ?grass (?:beds?|meadows?)|mangroves?|tidal|estuar\w*)\b")
_HAY = _rx(r"^(?:(?:\w+ )?(?:silages?|hay|haylage)(?: (?:bales?|samples?|feeds?))?|.*\bsilages? (?:for )?(?:cattle|cow) feeds?)$")
_HAY_FIELD = _rx(r"\bhay (?:fields?|meadows?)\b")

# Ground, water and air next to an animal, a crop or a machine.
_GROUND_FIRST = _rx(r"^(?:soils?|mud|sediments?)\b(?!.*\b(?:retail|product)\b)")
_AROUND_CARCASS = _rx(r"\b(?:ice|slush|water|brine)\b.*\b(?:around|from|used)\b.*\bcarcass|^water used to (?:process|wash)\b")
_MINE = _rx(r"\b(?:mines?|mining|slag|metallurg\w*)\b")
_SEAWATER = _rx(r"^(?:(?:surface|coastal|natural|open) )?(?:deep[- ]?sea ?water|sea ?water)\b(?!.*\b(?:aquacultur\w*|aquari\w*|tanks?|mesocosms?|microcosms?|enrich\w*|systems?|ballast|culture|incubat\w*|inoculat\w*|desalinat\w*|plants?|pipes?)\b)")
_DRINKING = _rx(r"\bdrinking ?water\b(?!.*\b(?:residuals?|sludge|waste\w*|sewage|leachate)\b)")
_REARING_WATER = _rx(r"\b(?:larvicultur\w*|rearing|hatchery|(?:shrimp|fish|prawn|oyster)(?: pond)? cultur\w*) (?:tank )?water\b|\brearing water\b")
_BARN_AIR = _rx(r"\b(?:air(?:borne)?|dust)\b.*\b(?:barns?|sheds?|stables?)\b")
_GARDEN_SOIL = _rx(r"\bgarden soils?\b")
_FLAT = _rx(r"^(?:[\w-]+ ){0,4}(?:tidal|mud|sand) ?flats?(?: (?:sediments?|areas?|sand|mud))?$")
_HIGH_AIR = _rx(r"\b(?:stratospher\w*|tropospher\w*|upper atmosphere)\b")

# Animals and plants that are ill, and food named after something else.
_ILL = _rx(r"\b(?:diseased|moribund|sick|dying|infected|suffering|dead|cholera|necrosis|johne'?s disease|spotty liver disease)\b")
_WATER_ANIMAL = _rx(r"\b(?:fish|shrimps?|prawns?|oysters?|clams?|mussels?|crabs?|lobsters?|salmon|trout|carp|eels?|larvae|chickens?|turkeys?|animals?|bats?|zebra|pigs?|cows?|cattle)\b")
_ICE_CREAM = _rx(r"\bice[- ]?cream\b|\braw cream\b")
_MILK_PRODUCT = _rx(r"\bmilk products?\b")
_ANIMAL_WORD = _rx(r"\b(?:clams?|fish|geoduck|insects?|thrips|larvae|fl(?:y|ies)|puppy|(?:nodule|lesion) swab)\b")
_NEVER_MEAT = {"Annelida", "Porifera", "Nematoda", "Platyhelminthes", "Tardigrada"}


def _named_by_host(row: Mapping[str, Any]) -> bool:
    return not is_missing(row.get("Host"))


def corrected_label(row: Mapping[str, Any]) -> str:
    """The label the words mean here, or an empty string when the present one stands."""
    raw = _text(row, "Isolation Source")
    if not raw:
        return ""
    label = str(row.get("Isolation_Source_SD") or "").strip()
    category, kind = CATEGORY_BY_LABEL.get(label, ""), host_kind(row)
    food = category == "Food"
    either = label in {ANIMAL_OR_FOOD, PLANT_OR_FOOD}
    vague = label in {"", COMBINED, ENVIRONMENT}
    engineered = category == "Wastewater and engineered"
    guessed_human = category == "Human" and not _named_by_host(row)

    if _INDUSTRIAL_FLUID.search(raw) and not engineered and kind != "human":
        return ENGINEERED
    if label == COMBINED and _OIL_FLUID.search(raw):
        return GEOLOGIC
    if (food or either or vague or category == "Plant") and not (food and _SOLD_AS_FOOD.search(raw)):
        if _VESSEL.search(raw) and not _KITCHEN_VESSEL.search(raw) and not _OTHER_FACTORY.search(raw):
            return WASTE if _WASTE_VESSEL.search(raw) else ENGINEERED
        if _WASTE_FERMENTATION.search(raw):
            return ENGINEERED
        if _PIG_BEDDING.search(raw):
            return AGRICULTURAL
    if (food or either or vague or category == "Plant" or (category == _NATURAL and "lagoon" in raw)) and _ORGANIC_WASTE.search(raw) and not _ROOT_ZONE.search(raw):
        return "" if label == "" and "mill" in raw else WASTE
    if (label in {"", PLANT, COMBINED, ENVIRONMENT, FOOD_PROCESSING} or food or guessed_human) and not _NODULE.search(raw):
        if label != FOOD_PROCESSING and not food and _FOOD_FACTORY.search(raw) and not re.search(r"\b(?:soils?|waste ?waters?|effluents?|sludge)\b", raw):
            return "dairy food" if re.match(r"(?:cheese|raw milk|milk) .*\bfrom\b", raw) else FOOD_PROCESSING
        if _OTHER_FACTORY.search(raw) and not re.search(r"\b(?:soils?|sediments?|rivers?|slag)\b", raw):
            return BUILT if _COOLING.search(raw) else ENGINEERED

    if label in {COMBINED, ENGINEERED, MARINE} and not kind and _WASHROOM.search(raw) and not re.search(r"\brain ?shower|\bmeteor", raw):
        return BUILT
    if category == "Human" and _OBJECT_NOT_PATIENT.search(raw) and not _PATIENT_MATERIAL.search(raw):
        return BUILT if "public" in raw else HEALTHCARE
    if label == COMBINED and not kind and _TREATMENT_ROOM.search(raw):
        return HEALTHCARE
    if label == COMBINED and "industrial hygiene" in raw:
        return ENVIRONMENT

    if label in {COMBINED, ANIMAL} and _MILK_PRODUCT.search(raw):
        return "dairy food"
    if label == COMBINED and re.search(r"\bciders?\b", raw):
        return FERMENTED
    if (label in {COMBINED, PLANT} or guessed_human) and _PALM_DRINK.search(raw):
        return FERMENTED if re.search(r"\bwine\b|\btoddy\b|\bferment", raw) else PLANT
    if (label == COMBINED or guessed_human) and _PALM_PLACE.search(raw):
        return SOIL if re.search(r"\bsoils?\b", raw) else PLANT
    if (label == COMBINED or guessed_human) and _CEREAL_EAR.search(raw):
        return PLANT
    if food and label not in {"dairy food"} and _ICE_CREAM.search(raw) and not re.search(r"\bpizza\b|\bsandwich", raw):
        return "dairy food"
    if food and "tumulus" in raw:
        return BUILT

    # Soil, water and air beside something edible.
    if food and _GROUND_FIRST.search(raw) and not re.search(r"\bmud (?:carp|crab)", raw):
        return AGRICULTURAL if re.search(r"\b(?:culture|aquaculture)(?: ponds?)?\b", raw) else SOIL
    if food and _AROUND_CARCASS.search(raw):
        return FOOD_PROCESSING
    if (food or label == FOOD_PROCESSING) and _MINE.search(raw):
        return GEOLOGIC
    if (food or label in {ENVIRONMENT, PLANT_OR_FOOD}) and _HAY.fullmatch(raw):
        return "animal feed"
    if (food or label in {ENVIRONMENT, "animal feed"}) and _HAY_FIELD.search(raw):
        return AGRICULTURAL
    if (engineered or category == "Laboratory") and _SEAWATER.search(raw):
        return MARINE
    if label == WASTE and _DRINKING.search(raw):
        return BUILT
    if (food or label == WATER) and _REARING_WATER.search(raw):
        return AGRICULTURAL
    if (label in {ANIMAL, ANIMAL_OR_FOOD} or food) and _BARN_AIR.search(raw):
        return AIR
    if label in {HEALTHCARE, BUILT} and _GARDEN_SOIL.search(raw):
        return SOIL
    if label in {COMBINED, ANIMAL_OR_FOOD} and _FLAT.search(raw):
        return MARINE
    if label in {"", ENVIRONMENT, BUILT, COMBINED} and _HIGH_AIR.search(raw):
        return AIR

    # The animal or plant itself.
    if label in {PLANT, PLANT_OR_FOOD} and kind in {"animal", "human"} and re.search(r"\b(?:caries|explants?)\b", raw):
        return human_status(row) if kind == "human" else ANIMAL
    if label in {PLANT, PLANT_OR_FOOD} and kind == "animal" and _ANIMAL_WORD.search(raw):
        return ANIMAL_CLINICAL if _ILL.search(raw) else ANIMAL
    if food and row.get("Host_Phylum") in _NEVER_MEAT:
        return ANIMAL
    if (food or label == FRESH) and _ILL.search(raw) and not _SOLD_AS_FOOD.search(raw) and not raw.startswith("water"):
        if kind == "animal" or (food and not kind and _WATER_ANIMAL.search(raw)):
            return ANIMAL_CLINICAL
        if food and (kind == "plant" or label == "plant/produce food product"):
            return PLANT
    if (category in {_NATURAL, "Environment type not stated"} or either) and _NODULE.search(raw) and not _MINERAL_NODULE.search(raw) and kind in {"", "plant"}:
        return PLANT
    if (category in {_NATURAL, "Environment type not stated"} or label in {ANIMAL_OR_FOOD, ANIMAL}) and kind in {"", "plant"} and _ORGAN_OF_PLANT.search(raw) and not _NOT_THE_ORGAN.search(raw):
        if label != ANIMAL or kind == "plant":
            return PLANT
    if (food or either) and _ROOT_ZONE.search(raw) and kind in {"", "plant"}:
        return SOIL if re.search(r"\bsoils?\b", raw) else PLANT
    if label == "plant/produce food product" and _CROP_PLANT.search(raw) and not _NOT_THE_ORGAN.search(raw) and not _SOLD_AS_FOOD.search(raw):
        return PLANT
    if kind == "plant" and label == ANIMAL_OR_FOOD:
        # "Viridiplantae" has no phylum, so these had been taken for animals.
        return OTHER_HOST if _ALGA.search(raw) else MARINE if _SHORE.search(raw) or _MARINE_TEXT.search(raw) else PLANT if _GREENERY.search(raw) or _ORGAN_OF_PLANT.search(raw) else PLANT_OR_FOOD
    if label == PLANT and row.get("Host_SD") == "Viridiplantae" and _ALGA.search(raw) and not re.search(r"\b(?:sea ?grass|leaves|trees?|soils?)\b", raw):
        return OTHER_HOST
    return ""
