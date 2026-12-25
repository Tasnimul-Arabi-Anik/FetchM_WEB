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
_ORGANIC_WASTE = _rx(r"\b(?:swine|cattle|pig|piggery|cow|food|kitchen|potato|starch|olive mill|milk product|slaughterhouse)[ -]wastes?\b(?!-? ?water)|\bprocessing effluents?\b|^(?:waste )?disposal plant$|\bblack liquor\b|\b(?:pulp|paper) mills?\b")
_TREATED = _rx(r"\bcompost\w*|\b(?:treating|treatment of) \w+ waste ?-?waters?\b|\banaerobic (?:fermentation|sludge|digest\w*|upflow)\b|\banaerobic s\w* .*\breactors?\b")
_WASTE_FERMENTATION = _rx(r"\bwaste[- ]corn ferment")
_PIG_BEDDING = _rx(r"\bfermentation beds?\b")
_FOOD_FACTORY = _rx(r"\b(?:milk powder|powdered (?:infant|milk)(?: formula)?|infant formula|dairy|cheese|chocolate|sugar)(?: (?:manufacturing|production|producing|processing))? (?:plants?|factor(?:y|ies)|facilit(?:y|ies))\b")
_OTHER_FACTORY = _rx(
    r"\b(?:wood ?-?working|(?:wood|cork)[- ]processing|oxygen[- ]producing|fuel ethanol(?: production)?|bio-?ethanol(?: production)?|oil production|chemical|paper|pulp|steel|textile|leather|tannery|dye\w*|metallurgical)(?: \w+)?"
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
_HAY = _rx(r"^(?:(?:[\w().-]+ ){0,5}silages?|(?:\w+ )?(?:hay|haylage)(?: (?:bales?|samples?|feeds?))?|.*\bsilages? (?:for )?(?:cattle|cow) feeds?)$")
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
_ILL = _rx(r"\b(?:diseased|moribund|sick|dying|infected|suffering|dead|endocarditis|(?:scab|dermal|skin) lesions?|cholera|necrosis|johne'?s disease|spotty liver disease)\b")
_WATER_ANIMAL = _rx(r"\b(?:fish|shrimps?|prawns?|oysters?|clams?|mussels?|crabs?|lobsters?|salmon|trout|carp|eels?|larvae|chickens?|turkeys?|animals?|bats?|zebra|pigs?|cows?|cattle)\b")
_ICE_CREAM = _rx(r"\bice[- ]?cream\b|\braw cream\b")
_MILK_PRODUCT = _rx(r"\bmilk products?\b")
_ANIMAL_WORD = _rx(r"\b(?:clams?|fish|geoduck|insects?|thrips|larvae|fl(?:y|ies)|puppy|(?:nodule|lesion) swab)\b")
_NEVER_MEAT = {"Annelida", "Porifera", "Nematoda", "Platyhelminthes", "Tardigrada"}


def _named_by_host(row: Mapping[str, Any]) -> bool:
    return not is_missing(row.get("Host"))


# Words for the material that was sampled. Without one, "marine" or "Red Sea" only says where the host lived.
_SAMPLED_PLACE = _rx(
    r"\b(?:\w*waters?|\w*sediments?|(?:top|sub)?soils?|sands?|mud|clay|air|aerosols?|dust|ice|snow|biofilms?|mats?|rocks?|stones?|rhizo\w*|root zone|compost\w*|manure|litter|bedding|ponds?|tanks?|aquari\w*|reservoirs?|"
    r"nests?|mounds?|burrows?|patch(?:es)?|traps?|baits?|swabs?|plankton|sludge|sewage|effluents?|feed|substrates?|surroundings?|galler(?:y|ies)|product|debris|cages?|pens?|core|grab|enrichment|mud ?flats?|padd(?:y|ies)|fields?|gardens?|hot springs?)\b")
_HEAD = _rx(r"\b(?:from|in|at|on|collected|under|near|living|inhabiting)\b|\(")
_BODY_PART = _rx(r"^(?:the )?(?:inner |whole |internal )?(?:guts?|pharynx|surfaces?|tissues?|intestin\w*|gills?|mantle|hemolymph|skin|mucus|shells?|eggs?|f(?:a)?eces|nephridia|(?:accessory|acessory) nidamental gland|pool of internal organs|coral mucus)\b")
_ALGAE = _rx(r"^(?:(?:marine|coastal|green|red|brown|toxic|intertidal|freshwater|stream) )*(?:algae?|macroalgae?|microalgae?|seaweeds?|diatoms?)(?: surface| [a-z-]+ [a-z]+)?$|^(?:green|red|brown) algae?, ")
_PLACE_OF_HOST = {"animal": ANIMAL, "plant": PLANT, "other": OTHER_HOST}


def _the_host_itself(row: Mapping[str, Any], raw: str, label: str, category: str, kind: str) -> str:
    """The submitter named a coral, a tick or a poplar, and the isolation source only the place or a part of it."""
    if category == "Food" and label == "egg product" and row.get("Host_Phylum") in {"Arthropoda", "Mollusca"} and raw == "eggs":
        return ANIMAL
    if label == AGRICULTURAL and kind == "animal" and raw in {"crop", "crops"}:
        return ANIMAL  # The crop of a chicken, not of a farmer.
    if category == _NATURAL and _ALGAE.match(raw) and kind in {"", "other", "plant"} and not _SAMPLED_PLACE.search(raw):
        return OTHER_HOST
    if category == _NATURAL and kind == "human" and re.match(r"(?:wounds?|cerebrospinal fluid)\b", raw):
        return human_status(row)
    own = "" if row.get("Host_SD") in {"Viridiplantae", "Metazoa"} else _PLACE_OF_HOST.get(kind, "")
    if not own or category not in {_NATURAL, "Environment type not stated"}:
        return ""
    ill = str(row.get("Host_Disease_SD") or "") not in {"", "healthy/no disease reported"} or row.get("Host_Health_State_SD") == "diseased" or bool(_ILL.search(raw))
    own = ANIMAL_CLINICAL if own == ANIMAL and ill else own
    if raw.startswith("environmental, "):
        rest = raw.removeprefix("environmental, ")
        return "" if _SAMPLED_PLACE.search(rest) or "swab" in rest else own
    if label == ENVIRONMENT:
        return ""
    head = _HEAD.split(raw)[0].strip()
    if _SAMPLED_PLACE.search(head):
        return ""
    genus = str(row.get("Host_SD") or "").lower().split(" ")[0]
    if _BODY_PART.match(raw) or (genus and genus in raw and genus in head) or (kind == "animal" and re.search(r"\b(?:nematodes?|ticks?|turtles?|toads?|frogs?|fish|oysters?|mussels?|clams?|mammals?|beetle eggs)\b", head)):
        return own
    return own if _named_by_host(row) and not _SAMPLED_PLACE.search(raw) else ""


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
    if label == FOOD_PROCESSING and _TREATED.search(raw):
        return WASTE
    if food or either or vague or category == "Plant":
        if _VESSEL.search(raw) and not _KITCHEN_VESSEL.search(raw) and not _OTHER_FACTORY.search(raw):
            return WASTE if _WASTE_VESSEL.search(raw) else ENGINEERED
        if _WASTE_FERMENTATION.search(raw):
            return ENGINEERED
        if _PIG_BEDDING.search(raw):
            return AGRICULTURAL
    if (food or either or vague or category == "Plant" or (category == _NATURAL and re.search(r"\blagoon\b|\bpiggery\b", raw))) and _ORGANIC_WASTE.search(raw) and not _ROOT_ZONE.search(raw):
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
    if (food or category == _NATURAL) and re.search(r"\b(?:tumulus|catacombs?)\b", raw) and not _GROUND_FIRST.search(raw):
        return BUILT
    if food and re.search(r"\bwalls? of\b.*\bcellar", raw):
        return FOOD_PROCESSING
    if label == COMBINED and re.search(r"\bpalm (?:brown )?sugar\b", raw):
        return "food/food product"
    if label == GEOLOGIC and re.search(r"\bbrine of\b.*\b(?:tofu|cheese|olives?|pickles?|cucumbers?)\b", raw):
        return FERMENTED
    if label in {AIR, WATER} and "humidifier" in raw:
        return BUILT
    if label in {WATER, BUILT, ENVIRONMENT, COMBINED} and kind != "human" and re.search(r"\bha?emodialysis\b", raw):
        return HEALTHCARE
    if label == ANIMAL and not _named_by_host(row) and re.fullmatch(r"(?:.*\benvironment of (?:a |the )?)?(?:small animal )?(?:veterinary|medical) clinic(?: for [\w ]+)?", raw):
        return HEALTHCARE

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
    if label in {COMBINED, ANIMAL_OR_FOOD, PLANT_OR_FOOD} and _FLAT.search(raw):
        return MARINE
    if label == COMBINED and not kind and re.search(r"\bbeach(?:es)?$|\bbeach sand\b", raw):
        return MARINE
    if label == BUILT and "dust" in raw and re.search(r"\b(?:desert|sahara\w*|cliffs?)\b", raw):
        return SOIL
    if label == WASTE and re.search(r"\bsediment\w*\b.*\blake\b", raw):
        return FRESH
    if label in {"", ENVIRONMENT, BUILT, COMBINED} and _HIGH_AIR.search(raw):
        return AIR

    # The animal or plant itself.
    if (own := _the_host_itself(row, raw, label, category, kind)):
        return own
    if label in {PLANT, PLANT_OR_FOOD, ANIMAL_OR_FOOD} and re.search(r"\bgrass ?grubs?\b", raw):
        return ANIMAL
    if label == ANIMAL and re.match(r"moss(?:es)?\b", raw):
        return PLANT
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
    if kind == "plant" and (label == ANIMAL_OR_FOOD or (label == PLANT_OR_FOOD and row.get("Host_SD") == "Viridiplantae")):
        # "Viridiplantae" has no phylum, so these had been taken for animals.
        return OTHER_HOST if _ALGA.search(raw) else MARINE if _SHORE.search(raw) or _MARINE_TEXT.search(raw) else PLANT if _GREENERY.search(raw) or _ORGAN_OF_PLANT.search(raw) else PLANT_OR_FOOD
    if label == PLANT and row.get("Host_SD") == "Viridiplantae" and _ALGA.search(raw) and not re.search(r"\b(?:sea ?grass|leaves|trees?|soils?)\b", raw):
        return OTHER_HOST
    return ""
