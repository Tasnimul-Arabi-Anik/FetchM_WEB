"""What two AI models, reading 4,500 new genomes blind, both saw differently from version 7.4 (docs/BLIND_TEST_4500.md).

Three kinds of corrections: the plant or animal a named food comes from, illnesses that no rule knew, and words that had
been taken for something else ("rock lobster" is a spiny lobster, "nut cracker" is a biscuit, "OT" beside a patient is no room).
"""

from __future__ import annotations

import re
from typing import Any, Callable, Mapping

from rare_wordings import ILLNESSES, WORDS_IN_NAMES
from source_category import ANIMAL, ANIMAL_CLINICAL, FOOD_PROCESSING, GEOLOGIC, HUMAN_NOT_STATED, MARINE, _text
from submitted_record import is_missing

_rx = lambda pattern: re.compile(pattern, re.I)
METHOD = "word_in_context"

# --- the species behind a food ----------------------------------------------------------------------------------------
_FOOD_HOSTS = tuple((_rx(pattern), name) for pattern, name in (
    (r"\balmonds?\b", "Prunus dulcis"), (r"\bpecans?\b", "Carya illinoinensis"), (r"\bpistachios?\b", "Pistacia vera"), (r"\bwalnuts?\b", "Juglans regia"), (r"\bcashews?\b", "Anacardium occidentale"), (r"\bhazelnuts?\b", "Corylus avellana"),
    (r"\bcilantro\b|\bcoriander\b", "Coriandrum sativum"), (r"\bspinach\b", "Spinacia oleracea"), (r"\blettuce\b|\bromaine\b", "Lactuca sativa"), (r"\bpapayas?\b", "Carica papaya"),
    (r"\bcantaloupes?\b|\bhoneydews?\b", "Cucumis melo"), (r"\bwatermelons?\b", "Citrullus lanatus"), (r"\bavocados?\b|\bguacamole\b", "Persea americana"), (r"(?<!husk )\btomato(?:es)?\b", "Solanum lycopersicum"), (r"\bsesame\b|\btahini\b", "Sesamum indicum"),
    (r"\bkratom\b", "Mitragyna speciosa"), (r"\bmoringa\b", "Moringa oleifera"), (r"\b(?:black|white) pepper(?:corns?)?\b|\bpeppercorns?\b", "Piper nigrum"), (r"\bturmeric\b", "Curcuma longa"), (r"\bcumin\b", "Cuminum cyminum"),
    (r"\bbasil\b", "Ocimum basilicum"), (r"\bpeanuts?\b", "Arachis hypogaea"), (r"\bcoconuts?\b", "Cocos nucifera"), (r"\bpeach(?:es)?\b|\bnectarines?\b", "Prunus persica"), (r"\bmango(?:e?s)?\b", "Mangifera indica"), (r"\bpineapples?\b", "Ananas comosus"),
    (r"\bsoy ?beans?\b", "Glycine max"), (r"\blentils?\b", "Lens culinaris"), (r"\bchick ?peas?\b|\bhummus\b", "Cicer arietinum"), (r"\bmung beans?\b|\bmoong\b", "Vigna radiata"), (r"\bfenugreek\b|\bmethi\b", "Trigonella foenum-graecum"),
    (r"(?<!sea )\bcucumbers?\b", "Cucumis sativus"), (r"\bcarrots?\b", "Daucus carota"), (r"\bcelery\b", "Apium graveolens"), (r"\bparsley\b", "Petroselinum crispum"), (r"(?<!sweet )\bpotato(?:es)?\b", "Solanum tuberosum"), (r"\bsunflower\b", "Helianthus annuus"),
    (r"\bstrawberr(?:y|ies)\b", "Fragaria x ananassa"), (r"\bmaize\b|(?<!pepper)\bcorn(?:meal)?\b", "Zea mays"),
    (r"\bpork\b|\bhogs?\b|\bprosciutto\b|\bbacon\b|(?<!turkey )(?<!beef )(?<!chicken )(?<!lamb )\bham\b|\bpigs?\b|\bswine\b", "Sus scrofa"), (r"\bbeef\b|\bveal\b|\bcows?\b|\bcattle\b|\bbovine\b", "Bos taurus"),
    (r"\bmutton\b|\blambs?\b|\bsheep\b|\bewes?\b", "Ovis aries"), (r"\bgoats?\b", "Capra hircus"), (r"\brabbits?\b", "Oryctolagus cuniculus"), (r"\bvenison\b|\bdeer meat\b", "Cervidae"), (r"\bbison\b", "Bison bison"),
))
_ANIMALS = {"Sus scrofa", "Bos taurus", "Ovis aries", "Capra hircus", "Oryctolagus cuniculus", "Cervidae", "Bison bison"}
# Another animal in the same words: which of the two was sampled is not known.
_OTHER_FOOD = _rx(r"\b(?:chickens?|turkeys?|poultry|ducks?|geese|goose|fish|salmon|tuna|shrimps?|prawns?|crabs?|squid|oysters?|clams?|mussels?|seafood|buffalo|camels?|horse|eggs?|mix(?:ed|ture)?|blend|assorted|substitutes?|imitation|vegan|"
                 r"plant[- ]based|flavou?r\w*|environment\w*|swabs?|sponges?|surfaces?|drains?|soil|orchard|water|facilit\w+|plant|equipment|feed|dogs?|cats?|pets?|mushrooms?|butterfl\w+|milk alternative|crumbs?|rinds?|beetles?|worms?|holy|black cumin|false|wild|thai)\b")
_FOOD_LABELS = {"Food", "Plant or plant food (not stated)", "Animal or animal food (not stated)"}
_FOOD_TYPES = {"food", "food product", "animal", ""}
_PLACE_OF_FOOD = _rx(r"\b(?:troughs?|farms?|fields?|barns?|house|slaughter\w*|abattoir|market|manure|feces|faeces|f(?:a)?ecal|stool|lagoon|pens?|trailer|truck|waste\w*|compost\w*|workers?|handlers?|root\w*|rhizospher\w*|inoculat\w*|media|medium|agar|broth|extract|fever|mint|islands?|bay|river|lake|creek|kimchi)\b")
_WHOLE = _rx(r"^(?:hogs?|pig carcass(?:es)?|beef carcass(?:es)?.*|rabbit carcass(?:es)?|piglets?|cow raw milk|almond kernels?)$")


def food_host(row: Mapping[str, Any]) -> str:
    """The one plant or animal that a food without a host names; nothing for mixed foods and for places."""
    if not is_missing(row.get("Host")):
        return ""
    source = _text(row, "Isolation Source")
    if not source or len(source) > 120:
        return ""
    sold = str(row.get("Submitted Source Type") or "").strip().lower() == "food" or not is_missing(row.get("Submitted Food Product")) or not is_missing(row.get("Submitted IFSAC Category"))
    if str(row.get("Submitted Source Type") or "").strip().lower() not in _FOOD_TYPES or _OTHER_FOOD.search(source) or _PLACE_OF_FOOD.search(source):
        return ""
    names = {name for pattern, name in _FOOD_HOSTS if pattern.search(source)}
    if len(names) != 1:
        return ""
    name = names.pop()
    # Without a food form the word itself must be all that is said: "tomato", "raw almond", "frozen avocado pulp".
    return name if sold or _WHOLE.search(source) or len(source.split()) <= 4 and not re.search(r"\b(?:from|of|in|on|with|near|isolat\w*|strain|disease\w*|lesion|infect\w*|leaf|leaves|plant|stem|seedlings?|gut|intestin\w*|lungs?|liver|nose|nasal|blood|skin|tissue|brain|ears?|eyes?|joints?|wound)\b", source) else ""


# --- a word that is no host --------------------------------------------------------------------------------------------
_NO_HOST = _rx(r"\b(?:mushroom|spent) compost\b|\birrigation water\b|\bnear (?:an? |the )?(?:\w+ )?(?:tree|palm)\b(?!.*\bbark\b)|\bnut ?crackers?\b|\bslaughter ?house (?:sinks?|floors?|drains?|walls?|environment)\b|\bon stones and plants\b")


def names_no_host(row: Mapping[str, Any]) -> bool:
    return is_missing(row.get("Host")) and bool(_NO_HOST.search(_text(row, "Isolation Source")))


_BETTER_HOST = {"Nephropidae": (_rx(r"\b(?:rock|spiny) lobsters?\b"), "Palinuridae"), "Turdidae": (_rx(r"\bred[- ]winged blackbirds?\b"), "Agelaius phoeniceus"),
    "Bos taurus": (_rx(r"^(?!.*\bbos\b).*\bbuffalo (?:calf|calves)\b"), "Bubalus bubalis"), "Aves": (_rx(r"\bbird'?s? eye chill?i\b"), "Capsicum")}


def better_host(row: Mapping[str, Any], present: str) -> str:
    pattern, name = _BETTER_HOST.get(present, (None, ""))
    if pattern is not None:
        return name if pattern.search(_text(row, "Host", "Isolation Source")) else ""
    if present == "Metazoa" and _text(row, "Host") == "animal" and re.fullmatch(r"human(?: samples?)?", _text(row, "Isolation Source")):
        return "Homo sapiens"
    return ""


# --- illnesses ----------------------------------------------------------------------------------------------------------
NEW_ILLNESSES = tuple((re.compile(pattern), label) for pattern, label in (
    (r"\bhigh blood pressure\b", "hypertension"), (r"^cap$", "pneumonia"), (r"^(?:uc|ibd)$", "inflammatory bowel disease"),
    (r"\b(?:cranio ?cerebral|brain|head|cerebral|intracranial) (?:trauma|injur(?:y|ies))\b|\bcerebral contusion\b", "traumatic brain injury"),
    (r"\bencephalorrhagia\b|\bsub ?arachnoid h(?:a)?emorrhage\b|\bdiscirculatory encephalopathy\b|\bcardiovascular and cerebrovascular\b", "stroke/cerebrovascular disease"),
    (r"\bcoronary heart disease\b", "coronary artery disease"), (r"\bheart failure\b", "cardiovascular disease"),
    (r"\b(?:renal|kidney) (?:failure|insufficiency)\b|\bur(?:a)?emia\b|\b(?:glomerulo)?nephritis\b|\bnephrotic syndrome\b", "kidney disease"),
    (r"\bfurunc(?:le|ulus)\w*\b|\bfolliculitis\b", "skin and soft tissue infection"), (r"\bacne(?: vulgaris)?\b", "acne"), (r"\bvulvo ?vaginits\b", "vaginitis"), (r"\bcorneal ulcers?\b", "keratitis"),
    (r"\b(?:type i+ )?(?:acute |chronic )?respiratory failure\b|\brespiratory distress(?: syndrome)?\b", "respiratory failure"),
    (r"\bburns?(?: injur(?:y|ies)| wounds?)?\b|\bburnt patient\b|\bthird degree burn\b", "burn"),
    (r"\b(?:poly ?|multiple )?trauma\b|\b(?:blast|surgical|multiple|electrical|spinal cord) injur(?:y|ies)\b|\bfractures?\b|^injury$", "injury"),
    (r"\bshipping fever\b|\bbovine respiratory syncytial virus\b", "bovine respiratory disease"),
    (r"\bchole(?:docho)?lithiasis\b|\bhepatolithiasis\b|\bcalculus of bile duct\b|\bgall ?stones?\b", "gallstone disease"),
    (r"\bencephalitis\b", "encephalitis"), (r"\bguill?ain[- ]?barr\w*(?: syndrome)?\b", "Guillain-Barre syndrome"), (r"\b(?:systemic )?lupus erythematosus\b", "systemic lupus erythematosus"),
    (r"\bsickle cell(?: disease| an(?:a)?emia)?\b|\baplastic an(?:a)?emia\b", "hematologic disease"), (r"\bspondylitis\b", "spondylitis"), (r"\bsynovitis\b", "arthritis"), (r"\bomphalitis\b", "omphalitis"),
    (r"\bair ?sac+ulitis\b", "airsacculitis"), (r"\bamerican foul ?brood\b|\bafb diseased\b", "American foulbrood"), (r"\bendometritisis\b", "endometritis"), (r"\bprostatitis\b", "prostatitis"), (r"\bpericarditis\b", "pericarditis"),
    (r"\bprostatic hyperplasia\b", "prostatic hyperplasia"), (r"\bpanbronchiolitis\b", "panbronchiolitis"), (r"\b(?:acute |chronic )?liver failure\b", "liver failure"), (r"\b(?:severe |chronic |acute )hepatitis\b", "hepatitis"),
    (r"\bbacterial blotch\b", "bacterial blotch"), (r"\bacute oak decline\b", "acute oak decline"), (r"\bsalpingitis\b|\bpyosalpinx\b", "salpingitis"), (r"\bneuro ?infections?\b", "infectious disease"),
))
NEW_ILLNESSES += ILLNESSES
MORE_ILL_WORDS = r"\binsufficiency\b|\blesions?\b|\bhyperplasia\b|\bhydroceph\w+|\bhypoxia\b|\bepilep\w+|\bmalnutrition\b|\bfistula\b|\bjaundice\b|\bembolism\b|\bhypertension\b|\bhigh blood pressure\b|\bcalculus\b|\bpleural effusion\b|\borgan dysfunction\b|\bpyosalpinx\b|\blupus\b|\bstrictures?\b"
_UNWELL = _rx(r"\b(?:non|not|un)[- ]?healthy\b")


def health_of(row: Mapping[str, Any]) -> str | None:
    """"Non healthy" is not healthy, and a patient without cystic fibrosis is not ill because of the word."""
    present = str(row.get("Host_Health_State_SD") or "")
    if present == "healthy" and _UNWELL.search(_text(row, "Host Health State", "Host Disease")):
        return "diseased"
    if present == "diseased" and not str(row.get("Host_Disease_SD") or "") and str(row.get("Host_Health_State_SD_Method") or "") in {"disease_inference", "negated_disease_corrected"}:
        stated = _text(row, "Host Disease")
        if re.fullmatch(r"non[- ]?(?:cystic fibrosis|cf|diarrh(?:o)?ea)", stated) and is_missing(row.get("Host Health State")):
            return ""
    return None


# --- words taken for something else --------------------------------------------------------------------------------------
_SAMPLES = tuple((_rx(pattern), wrong, right) for pattern, wrong, right in (
    (r"\bapple snails?\b", {"apple"}, "squid/octopus/snail"), (r"\bnut ?crackers?\b", {"tree nut"}, "cereal/flour/bakery product"), (r"\bpizza\b(?!.*\b(?:dough|flour)\b)|\bmacaroni (?:and|&) cheese\b", {"cheese", "yogurt/fermented milk", "beef", "tomato"}, "ready-to-eat/mixed food"),
    (r"\bfractur(?:e|ing) fluid\b", {"medical device/catheter"}, "groundwater"), (r"\bdropping boards?\b", {"feces/stool"}, "environmental surface/swab"),
    (r"^(?!.*\brhizosphere\b).*\bsoil (?:near|surrounding|associated|of|from|around)\b.*\broots?\b", {"plant root"}, "rhizosphere soil"), (r"\bcovered soil\b", {"plant tissue"}, "soil"), (r"\bgas ?works\b.*|.*\bgas ?works\b", {"agricultural soil"}, "soil"),
    (r"^(?:kidney|renal|liver) (?:preservation fluid|aspirate|fluid)$|^renal aspirate$|\bdraining liquid of kidney\b", {"kidney tissue", "liver tissue"}, "body fluid/aspirate (not specified)"),
    (r"^lung (?:aspirate|fluid)s?$", {"lung tissue"}, "respiratory specimen"), (r"\bdrainage from .*\bwound\b", {"biopsy/tissue"}, "wound exudate/discharge"),
    (r"\bhands? surface of\b.*\bworkers?\b", {"environmental surface/swab"}, "skin specimen"), (r"\bfood production facility\b|\bmixer for raw meat\b", {"meat (type not stated)"}, ""),
))
_SAMPLES = WORDS_IN_NAMES + _SAMPLES
_HOT = _rx(r"\b(?:hot|thermal|geothermal|sulph?ur|sulfur) (?:water )?(?:springs?|streams?)\b")
_PERSON_LABELS = {"healthcare-associated environment", "healthcare facility"}


def correct(row: dict[str, Any], write: Callable[..., None], group_of: Callable[[str], str], category_of: Mapping[str, str], known: Any) -> None:
    source, sample = _text(row, "Isolation Source"), str(row.get("Sample_Type_SD") or "")
    for pattern, wrong, right in _SAMPLES:
        if sample in wrong and pattern.search(source):
            write("Sample_Type_SD", right, METHOD, group_of)
            break
    if _text(row, "Environment (Local Scale)") == "urine catheter" and sample == "urine" and not source:
        write("Sample_Type_SD", "medical device/catheter", METHOD, group_of)
    if re.search(r"(?<!non )(?<!non-)\bhospital waste ?water\b", source) and sample == "wastewater":
        write("Sample_Type_SD", "hospital wastewater", METHOD, group_of)
    label, better, group = str(row.get("Isolation_Source_SD") or ""), "", None
    if label == "freshwater/inland water" and _HOT.search(_text(row, "Isolation Source", "Environment (Local Scale)", "Environment (Broad Scale)")):
        better = GEOLOGIC
    elif label == "soil/terrestrial environment" and re.fullmatch(r"rocks?(?: samples?)?", source) and is_missing(row.get("Host")):
        better = GEOLOGIC
    elif label == "meat product" and re.search(r"\bfood production facility\b|\bmixer for raw meat\b", source):
        better = FOOD_PROCESSING
    elif label in _PERSON_LABELS and re.search(r"(?<!non )(?<!non-)\bhospital waste ?water\b", source):
        better = "wastewater/organic waste"
    elif label in _PERSON_LABELS and (source == "ot" and row.get("Host_SD") == "Homo sapiens" or re.search(r"\bhands? surface of\b.*\bworkers?\b", source)):
        better, group = HUMAN_NOT_STATED, "Human"
    if better:
        write("Isolation_Source_SD", better, METHOD)
        row["Source_Category_SD"], row["Source_Category_SD_Method"] = group or category_of.get(better, ""), "isolation_source"
    site = str(row.get("Isolation_Site_SD") or "")
    if site == "organ/tissue site" and re.search(r"\bbone meal\b", source):
        write("Isolation_Site_SD", "", "missing")
    elif site == "skin/body surface" and re.fullmatch(r"bld\b.*", _text(row, "Isolation Site")):
        write("Isolation_Site_SD", "", "missing")
        if not str(row.get("Sample_Type_SD") or ""):
            write("Sample_Type_SD", "blood", "sample_material", group_of)
    elif site == "skin/body surface" and re.match(r"bone\b(?!.*\bskin\b)", source):
        write("Isolation_Site_SD", "organ/tissue site", METHOD)
    elif site == "nasal cavity/sinus/upper respiratory tract" and re.search(r"\bsinus tract\b", source):
        write("Isolation_Site_SD", "wound", METHOD)
    if (health := health_of(row)) is not None:
        write("Host_Health_State_SD", health, "negated_disease_corrected" if health else "missing")


# --- choices made by the owner of FetchM on 28 December 2026 ----------------------------------------------------------------
CHOICE = "agreed_definition"
_SALT = _rx(r"\bsalterns?\b|\bbrines?\b|\bsalt ?pans?\b|\bsalt ponds?\b")
_SEA = _rx(r"\b(?:marine|ocean\w*|seas?|seawater)\b")
_NO_SEA = _rx(r"\b(?:permafrost|cryopegs?|boreholes?|mines?|oil|lakes?|terrestrial|subsurface)\b")
_GUT_ILLNESS = {"gastroenteritis", "enteritis", "infectious disease"}
_NO_SIGN_SAMPLES = {
    "", "urine", "feces/stool", "gut sample (material not stated)", "cecal sample (material not stated)", "rectal/perianal swab", "rectal/perianal specimen", "cloacal swab", "nasal swab", "nasal specimen", "nasopharyngeal swab",
    "throat/oropharyngeal swab", "throat/oropharyngeal specimen", "saliva", "milk", "skin specimen", "skin swab", "swab (site not stated)", "body fluid/aspirate (not specified)",
}
_SIGN = _rx(
    r"\b(?:clinic\w*|veterin\w*|vet|diagnos\w*|necrops\w*|autops\w*|lesions?|ulcers?|wounds?|abscess\w*|pus|dead|death|died|mortality|patients?|cases?|abort\w*|ill|illness|sick\w*|diseas\w*|infect\w*|outbreaks?|symptom\w*|surgical|surgery|"
    r"catheter\w*|cathet\w*|cysto\w*|puncture|drain\w*|discharge|biops\w*|hospital\w*|treat\w*|fetus|fetal|stillb\w*|mastiti\w*|diarrh\w*|scours?|pathogenic|inflam\w*|\w+itis|\w+emia|swollen|tumou?rs?)\b"
)


def agreed_choices(row: dict[str, Any], write: Callable[..., None]) -> None:
    label = str(row.get("Isolation_Source_SD") or "")
    disease = str(row.get("Host_Disease_SD") or "")
    stated = _text(row, "Host Disease")
    # "Salmonella gastroenteritis" is salmonellosis.
    if disease in _GUT_ILLNESS and re.search(r"\bsalmonell\w*\b", stated) and not re.search(r"\bnon\b|\bnot\b|\be\.? ?coli\b|\bcolisep\w*|\bcarrier", stated) and str(row.get("Organism Name") or "").startswith("Salmonella"):
        write("Host_Disease_SD", "salmonellosis", CHOICE)
    # Salt ponds and brine pools are marine only where the sea is named.
    places = _text(row, "Isolation Source", "Environment (Broad Scale)", "Environment (Local Scale)", "Environment Medium", "Submitted Metagenome Source", "Submitted Geographic Location")
    if label == GEOLOGIC and _SALT.search(places) and _SEA.search(places) and not _NO_SEA.search(places):
        write("Isolation_Source_SD", MARINE, CHOICE)
    # The urine of an animal is clinical only where an illness, a clinic or a diagnosis is named.
    if label == ANIMAL_CLINICAL and str(row.get("Source_Category_SD") or "") == "Animal" and disease in {"", "healthy/no disease reported"} and str(row.get("Host_Health_State_SD") or "") not in {"diseased", "symptomatic"}:
        said = _text(
            row, "Isolation Source", "Isolation Site", "Host", "Host Disease", "Host Health State", "Submitted Host Description", "Sample Type", "Submitted Animal Environment", "Submitted IFSAC Category", "Submitted Source Type",
            "Environment (Broad Scale)", "Environment (Local Scale)", "Environment Medium", "Submitted Ontology Term",
        )
        title = re.sub(r"pathogen: clinical or host-associated sample from|clinical or host-associated", " ", _text(row, "BioSample Title", "BioSample Description"))
        if str(row.get("Sample_Type_SD") or "") in _NO_SIGN_SAMPLES and not _SIGN.search(re.sub(r"clinical or host-associated", " ", said)) and not _SIGN.search(title):
            write("Isolation_Source_SD", ANIMAL, CHOICE)
