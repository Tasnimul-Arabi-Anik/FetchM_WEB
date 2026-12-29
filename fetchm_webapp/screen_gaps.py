"""Second part of the full screen: labels left empty although the record names the thing, and a few wrong ones.

Read on 30 December 2026 from the last 127 batches of GPT-6.3 Astra's blind answers (docs/FULL_SCREEN.md). The tables only
fill an empty label; the short lists named WRONG replace one label by another when the words leave no doubt.
"""

from __future__ import annotations

import re
from typing import Any, Callable, Mapping

from source_category import _text
from submitted_record import is_missing

METHOD = "full_screen"
_rx = lambda pattern: re.compile(pattern, re.I)
_table = lambda rows: tuple((_rx(pattern), label) for pattern, label in rows)
_BROAD, _LOCAL, _MEDIUM, _META = "Environment (Broad Scale)", "Environment (Local Scale)", "Environment Medium", "Submitted Metagenome Source"
_BODY = {"Human", "Animal", "Host type not stated"}


def _first(table: Any, text: str) -> str:
    return next((label for pattern, label in table if pattern.search(text)), "") if text else ""


# --- hosts --------------------------------------------------------------------------------------------------------------
_KIND = r"(?:(?:raw|fresh|frozen|cooked|peeled|deveined|headless|shell|on|sea|marine|live|whole|green|marsh|black|dried|smoked|minced|retail|field|organic|baby|bagged|washed|cut|young|imported/domestic|ground|food|sliced)[ ,-]+)*"
_NAMED_FOOD = _table((
    (rf"^{_KIND}tuna(?: (?:steak|cube|salad|\d+))?$", "Thunnini"), (rf"^(?:fish-)?{_KIND}(?:nova )?salmon(?: \(sa\))?$|^bacterial strain isolated from smoked salmon$|^raw material salmon mixture$", "Salmonidae"),
    (rf"^{_KIND}(?:shrimps?|prawns?)(?: (?:bait|homogenized tissue dilution))?$", "Decapoda"), (rf"^{_KIND}crabs?(?: ?meat)?$", "Brachyura"), (rf"^{_KIND}oysters?(?:[- ](?:surface|gut|meat|homogenized tissue dilution))?$", "Ostreidae"),
    (rf"^{_KIND}oregano$", "Origanum vulgare"), (rf"^{_KIND}arugula$|^arugula purchased from\b", "Eruca sativa"), (r"^chia (?:powder|seeds?|flour)$", "Salvia hispanica"), (rf"^{_KIND}spinach$", "Spinacia oleracea"), (rf"^{_KIND}broccoli$", "Brassica oleracea var. italica"), (rf"^{_KIND}kale$", "Brassica oleracea var. viridis"),
    (rf"^{_KIND}zucchinis?$", "Cucurbita pepo"), (rf"^{_KIND}cantaloupe?s?$|^{_KIND}canteloupe$", "Cucumis melo"), (rf"^{_KIND}raisins?$", "Vitis vinifera"), (r"^paprika(?: powder)?$|^chill?i$|^hot peppers?$", "Capsicum"), (r"^flax ?seeds?(?: flour)?$", "Linum usitatissimum"),
    (r"^young turkeys?$", "Meleagris gallopavo"), (r"^broiler chickens?$", "Gallus gallus"), (r"^beef (?:liver|carcass)\b|^animal-beefcattle-|^beaf$|^oxtail$|^heifers?$|^bull prepuce$", "Bos taurus"), (r"^porcine meat$|^market hog swab$|^cecal sow$|^pig cecal content\b", "Sus scrofa domesticus"),
    (r"^(?:food(?: isolate)?[ ;]*[\[(]?)?\s*poultry rinse\b|^animal-poultry-|^poultry \((?:meat|fecal)\)$|^poultry - (?:sliced meat|complete carcass)$", "Aves"),
))
_CROP_ROOTS = {"tomato": "Solanum lycopersicum", "maize": "Zea mays", "corn": "Zea mays", "wheat": "Triticum aestivum", "rice": "Oryza sativa", "soybean": "Glycine max", "barley": "Hordeum vulgare", "potato": "Solanum tuberosum"}
_PEOPLE = _rx(r"\b(?:icu staff|staff rectal|health ?care workers?|farm[- ]?workers?|butcher hands?|hand rinse|cystic fibrosis (?:isolate|lung|patients?)|cf sputum|war ?wound|healthy participants|sporadic listeriosis case)\b|^copd$|^patients$|^workers?$")
_NOT_PEOPLE = _rx(r"\b(?:animals?|veterinary|dogs?|cats?|canine|feline|equine|horses?|bovine|swine|pigs?|poultry|chickens?|mouse|mice|rooms?|beds?|sinks?|drains?|surfaces?|floors?|environment\w*|sewage|wastewater|shoes?|boots?|soles?|gowns?|gloves?|media|medium)\b")
_ONE_ANIMAL = _table((
    (r"\bchickens?\b|\bbroilers?\b", "Gallus gallus"), (r"\bcattle\b|\bcows?\b|\bbovine\b|\bbeef\b", "Bos taurus"), (r"\bpigs?\b|\bswine\b|\bpork\b", "Sus scrofa domesticus"), (r"\bsheep\b|\bovine\b", "Ovis aries"), (r"\bgoats?\b|\bcaprine\b", "Capra hircus"), (r"\bducks?\b", "Anas platyrhynchos"),
    (r"\bturkeys?\b", "Meleagris gallopavo"), (r"\bdogs?\b", "Canis lupus familiaris"), (r"\bcats?\b", "Felis catus"), (r"\bhorses?\b", "Equus caballus"), (r"\bgeese\b|\bgoose\b", "Anser"), (r"\bshrimps?\b", "Decapoda"), (r"\bsea ?gulls?\b", "Laridae"), (r"\bcrabs?\b", "Brachyura"),
))
_BIRDS = {"Gallus gallus", "Anas platyrhynchos", "Meleagris gallopavo", "Anser", "Laridae"}
_MAMMALS = {"Bos taurus", "Sus scrofa domesticus", "Ovis aries", "Capra hircus", "Canis lupus familiaris", "Felis catus", "Equus caballus"}
HOST_TAXIDS = {"Thunnini": "186749", "Origanum vulgare": "39352", "Salvia hispanica": "49212", "Eruca sativa": "29727", "Brachyura": "6752", "Aves": "8782"}


def named_host(row: Mapping[str, Any], present: str) -> str:
    """The host that the source names while the host field is empty, or holds only 'animal', 'bird' or the bacterium itself."""
    source, host = _text(row, "Isolation Source"), _text(row, "Host")
    if present in {"Metazoa", "Mammalia", "Aves"}:
        names = {name for pattern, name in _ONE_ANIMAL if pattern.search(source)}
        name = names.pop() if len(names) == 1 and len(source) < 60 else ""
        return "" if re.search(r"\b(?:farms?|feed|ticks?|flea|fly|flies|lice|mites?|litter|manure|environment\w*)\b", source) or present == "Aves" and name not in _BIRDS or present == "Mammalia" and name not in _MAMMALS else name
    germ = str(row.get("Organism Name") or "").lower().split()
    if present or not (is_missing(row.get("Host")) or germ and host.split()[:1] == germ[:1]):
        return ""
    if is_missing(row.get(_META)) and (name := _first(_NAMED_FOOD, source) or _first(_NAMED_FOOD, _text(row, "Submitted Food Product") or _text(row, _MEDIUM) if not source else "")):
        return name
    if match := re.match(r"(tomato|maize|corn|wheat|rice|soybean|barley|potato) rhizospheres?(?: soil)?(?: from\b.*)?$", source):
        return _CROP_ROOTS[match[1]]
    places = _text(row, "Isolation Source", "Sample Type", "Host Disease", _BROAD)
    if any(_PEOPLE.search(part) for part in places.split(" ; ")) and not _NOT_PEOPLE.search(places):
        return "Homo sapiens"
    return "Bos taurus" if re.search(r"\bfluid of (?:beef|dairy) cattle\b", _text(row, _BROAD, _LOCAL)) else ""


# --- samples ------------------------------------------------------------------------------------------------------------
_BODY_SOURCE = _table((
    (r"^(?:sterile|joints?(?: (?:space|sample))?|(?:hip|knee|ankle|upper ankle|shoulder|elbow|wrist) joint|hip/knee|abdominal cavity(?: sample)?|pert?oneal cavity)$", "sterile site specimen"),
    (r"^(?:spine|vertebra\w*|ischium|sacrum|skeletal|femoral head(?: necrosis)?|(?:right |left )?(?:femoral head|tibiotarsus|femur|tibia))$", "bone tissue"),
    (r"^(?:(?:dead |goose |chicken |duck |quail )?embryos?|afterbirth(?: material)?)$", "placental/fetal tissue"), (r"^(?:punctate|punctuat|punktat|patient fluids?|human, fluids|transthoracic needle aspiration)$", "body fluid/aspirate (not specified)"),
    (r"^(?:dta|etta)$|^tra(?:ch|qu)\w* (?:aspirate|wash)$", "tracheal/bronchial aspirate"), (r"^(?:perit|pert) fld$|^abdominal dropsy$|^paracentesis$", "peritoneal/ascitic fluid"), (r"^(?:suppuration|fester)$", "pus/abscess material"), (r"^wondvocht$", "wound exudate/discharge"),
    (r"^(?:pituita|smegma)$", "mucus"), (r"^(?:urine|ur|natriuresis|bladder urine)$", "urine"), (r"^(?:pernasal|middle meatus|choana|nares|chondroid)$", "nasal specimen"), (r"^oropharinx$|^(?:palatine )?tonsils?$|^oropharynx$", "throat/oropharyngeal specimen"), (r"^rectal ?swab$|^rectalswab$", "rectal/perianal swab"),
    (r"^(?:skin and soft (?:sample|parts|tissues?)|(?:cat )?nape|tegument|groin|animal hide|broiler neckskins|calf hide on farm|retroauricular crease|patient-ankles/scd)$", "skin specimen"), (r"\bdiabetic foot sample\b|\brash\b.*\berysipelas\b|^bed ?sore$|^scratches lesion ?\d*$", "wound/lesion specimen"),
    (r"^(?:driveline|central venous access devices?|total knee hardware|bandage contact lens|feeding tube|enteral feeding tube)$", "medical device/catheter"), (r"^(?:colorectum|jejenum|pig - jejenum|enteric pool|gi|git|esophagus pine siskin)$", "gut sample (material not stated)"),
    (r"^(?:broiler |calf )?(?:ceacal sample|ceacum)$|^cecalswine$", "cecal sample (material not stated)"), (r"^(?:farm-worker excrete)$", "feces/stool"), (r"^mik sample$", "milk"), (r"^(?:serosa|infected pancreatic necrosis|intervertebral disc)$", "biopsy/tissue"),
    (r"^(?:salpinx|glandes de bartholin|scrotum|posterior fornix)$", "genital/reproductive tract specimen"), (r"^(?:pulmonary|protected distal sampling)$", "respiratory specimen"), (r"^venous$|^bl$|^wb$|^transcatheter bc$", "blood"),
    (r"^(?:perioperative sample|intraoperative|biological specimens?|biospecimen|biological sample|(?:de-identified )?patient (?:sample|specimen)|surgical/procedure specimen|infection culture|epidemic materials?|necroptic material|various material|clinical patients?)$", "clinical specimen (type not stated)"),
))
_BODY_FIELDS = _table((  # sample type, tissue and environment fields that hold nothing but the specimen
    (r"^balf$", "bronchoalveolar lavage fluid"), (r"^punktat$|^body fluid$", "body fluid/aspirate (not specified)"), (r"^tissus$", "biopsy/tissue"), (r"^(?:inpatient samples?|clinical|clinical (?:isolate|specimen|sample)s?|isolate from patient sample)$", "clinical specimen (type not stated)"), (r"^otorr?h(?:o)?ea$", "ear specimen"),
    (r"^ascites$|^perit$|^human abdominal fluid$", "peritoneal/ascitic fluid"), (r"^human (?:feces|stool)$|^fea?cal sample$|^facel$|^selles\b", "feces/stool"), (r"^(?:human |insect )?gut(?: microbiome)?$|^intestine environment$|^digestive tract$|^git?$|^colorectum$", "gut sample (material not stated)"),
    (r"^human throat$|^pharyngeal microbiota$|^oropharynx$|^tonsils?$", "throat/oropharyngeal specimen"), (r"^human pharyngeal swab$", "throat/oropharyngeal swab"), (r"^anal swabs?(?: specimens?)?$", "rectal/perianal swab"), (r"^cornea$", "eye specimen"), (r"^ileal contents?$", "gut content"), (r"^tracheal wash$", "tracheal/bronchial aspirate"),
    (r"^endometrium$", "genital/reproductive tract specimen"), (r"^endocervical$", "cervical specimen"), (r"^semen$", "semen"), (r"^milk$", "milk"), (r"^liver abscess$", "pus/abscess material"), (r"^human blood sample$|^wb$", "blood"), (r"^human sputum$", "sputum"), (r"^nares$", "nasal specimen"), (r"^groin$|^skin environment$|^skin and soft tissues?$", "skin specimen"),
    (r"^(?:right |left )?(?:femoral head|tibiotarsus)$|^femoral head necrosis$|^spine$", "bone tissue"), (r"^joints?$", "sterile site specimen"), (r"^feeding tube$", "medical device/catheter"), (r"^udder$", "biopsy/tissue"),
))
_SURFACES = _rx(
    r"^(?:incubator|mobile devices?|ecg monitors?(?:[ ,].*)?|bed ?sheets?|bed ?linen|quilts?|work shoes?|.*\bshoe soles?|footwear soles?|medical staff soles|overshoe\b.*|chicken shed overboot|shipment liner\b.*|(?:box )?liner|infusion (?:stands?|pump)\b.*|bed controllers?\b.*|tv remote|transport crates?|bedpan washer|teat cup liners?|lockers?(?: \w+)?|commode|"
    r"medication trolley|ward, nurse trolley|computers?(?: \w+ \w+)?|restraint belt|cleaning wipe|deli case\b.*|dairy case|utensils?|baby (?:cot|warmer)|strainer|hair cutting kit|shopping cart wheels|dish towel|weighing scale|bird feeder|milking system|kitchen counter ?top|care cart|shared massager|spacecraft hardware|call button|(?:bed control|tv buttons|call button|curtain|table|toilet seat|bedrail) , facility\b.*|"
    r"fomites?|lavabo|hopper|(?:cattle|bovine) barrier|cleaned track|ward bed unit \d+|surfaces surveillance|large white lugs\b.*|farm worker shoe sole|cage)$")
_DEVICES = _rx(r"^(?:nebuli[sz]ers?|syringe drivers?|stethoscopes?)(?: \w+ \w+)?$|^(?:room stethoscope|scope|duedonoscope instrument|duodenoscope|bronchoscope|medical equipment|enteral feeding tube)$")
_NATURE_SOURCE = _table((
    (r"^(?:coalvale silty clay|baengnokdam summit crater area\b.*)$", "soil"), (r"^(?:river ?water from\b.*|seasonal stream)$", "river/stream water"), (r"^(?:alpine lake|inland artificial lake|lake|lake/pond|lake (?:washington|wilcox))$", "lake/reservoir water"), (r"^vadose zone seepage\b|^soil seepage \(lysimeters\)", "water"),
    (r"^ww (?:barachois|vallon-hoarau)$", "wastewater"), (r"^(?:carnivorous plant phytotelma)$", "water"), (r"^deep-sea cold seep carbonates$", "rock/mineral"),
))
_NATURE_FIELDS = _table(((r"^soil$", "soil"), (r"^(?:sea water|seawater|ocean water|coastal sea water|artificial sea water)$", "seawater"), (r"^water$", "water"), (r"^biomat$", "microbial mat"), (r"^waste ?water$|^treated effluent$", "wastewater"), (r"^wastewater/sludge$", "sludge"), (r"^rhizosphere(?: soil)?$", "rhizosphere soil"), (r"^lake water$", "lake/reservoir water")))
_PLANT_SOURCE = _table(((r"^(?:infected vegetal samples|diseased and symptomatic corn plants|walnut tree|onion neck|diseased strawberry|grass core)$", "plant tissue"), (r"\bnodules?$", "root nodule")))
_PLANT_FIELDS = _table(((r"^(?:fabeae )?root nodules?$|^(?:host )?nodules?(?: isolate)?$", "root nodule"), (r"^endosphere$|^root endosphere$", "plant endosphere"), (r"^rhizosphere$", "rhizosphere soil"), (r"^plant$|^cankerous wood$", "plant tissue")))
_FARM_SOURCE = _table(((r"^(?:bovine )?slurry(?: tank)?$", "manure"), (r"^ensilage$|^feed, plant-based$", "animal feed"), (r"\bslaughterhouse worker shoe sole$", "environmental surface/swab")))
_UNSTATED = _rx(r"^(?:environemental|envrionmental|enviroment|enviornmental|environment|env|environmental)$")


def _bare(value: str) -> str:
    return re.sub(r"\s*[\[(](?:envo|uberon|foodon|ncit|po)[\s:_]*\w+[\])]", "", value).strip()


def _empty_sample(row: Mapping[str, Any]) -> str:
    group, source, host = str(row.get("Source_Category_SD") or ""), _bare(_text(row, "Isolation Source")), _text(row, "Host")
    fields = [_bare(_text(row, name)) for name in ("Isolation Site", "Sample Type", _BROAD, _LOCAL, _MEDIUM)]
    if re.search(r"\bboot ?socks?\b", f"{host} {source}"):
        return "environmental surface/swab"
    if group != "Food" and _DEVICES.search(source):
        return "medical device/catheter"
    if group not in {"Food", "Plant"} and _SURFACES.search(source):
        return "environmental surface/swab"
    if label := _first(_NATURE_SOURCE, source):
        return label
    if group in _BODY:
        source_label = _first(_BODY_SOURCE, source)
        return source_label or next((label for field in fields if (label := _first(_BODY_FIELDS, field))), "")
    if group == "Plant":
        return _first(_PLANT_SOURCE, source) or next((label for field in fields if (label := _first(_PLANT_FIELDS, field))), "")
    if group == "Farm and food production":
        return _first(_FARM_SOURCE, source)
    if _UNSTATED.search(source) and group not in {"Food", ""}:
        return "environmental material (type not stated)"
    if not source and group in {"Natural environment", "Wastewater and engineered"}:
        return next((label for field in [host, *reversed(fields)] if (label := _first(_NATURE_FIELDS, field))), "")
    return _first(_NATURE_FIELDS, host) if source and group in {"Natural environment", "Wastewater and engineered"} else ""


_SEVERAL = "swab (several body sites)"
_MANY_SITES = _rx(
    r"\bvaginal and perianal\b|\baxilla\s*/\s*groin\s*/\s*per\w+|\bnose[, -]+throat\b.*|\bnose[- ]throat[- ]inguinal\b|\bnose-inguinal\b|\bnares ?- ?skin\b|\bnares (?:and|or) (?:peri ?rectal|umbill?icus)\b|\bgepoolt\b|\binguinal ?/ ?rectal\w*|\boropharynx/nasopharynx/rectum\b|\bnasopharyngeal and oropharyngeal swab\b|\bkeel en/of neus\b")
_CARCASS = {"Bos taurus": "beef carcass", "Sus scrofa": "pork carcass", "Sus scrofa domesticus": "pork carcass", "Gallus gallus": "chicken carcass", "Meleagris gallopavo": "turkey carcass", "Aves": "poultry carcass", "Anas platyrhynchos": "poultry carcass"}
_WRONG_SAMPLES = tuple((wrong, _rx(pattern), right) for wrong, pattern, right in (
    ({"sediment"}, r"^sediment permeated by saline water$", "marine sediment"), ({"soil"}, r"^(?:river|stream) bed soil$", "river/stream sediment"), ({"soil", "agricultural soil", "plant root"}, r"^root nodules?$", "root nodule"), ({"rhizosphere soil"}, r"^rhizoplane$", "plant root"),
    ({"seawater"}, r"\bestuarine (?:surface )?(?:sea)?water\b", "estuarine/brackish water"), ({"water", "seawater"}, r"^water from hydrothermal vent$", "hydrothermal fluid"), ({"water"}, r"^subsurface fluids?$", "groundwater"), ({"lake/reservoir water"}, r"^saline lake water$", "saline water"),
    ({"water", "irrigation/agricultural water"}, r"^(?:water ?\(aquaculture\)|rearing water|fish ?pond water|fish culture water|water for holding live freshwater fish|water:? (?:from )?shrimp farm)$", "aquaculture/pond water"), ({"environmental surface/swab", "wastewater", "water"}, r"^vadose zone seepage\b", "water"),
    ({"wastewater"}, r"^freshwater sample from upstream of wastewater treatment plant$", "fresh water"), ({"wastewater", "sewage"}, r"(?<!non-)(?<!non )\bhospital (?:sewage|effluent|wastewater)\b|^wastewater from\b.*\bhospital\b", "hospital wastewater"), 
    ({"animal feed"}, r"\bpig ears?\b|\bpizzles?\b|\bpuppy food\b", "pet food/treat"), ({"bean/legume"}, r"^(?:cocoa|cacao) beans?$|^alfalfa seeds?$", "edible seed"), ({"fish"}, r"^smoked (?:herring|trout|mackerel|tuna|eel|whitefish)$", "smoked fish/fish product"), ({"food (type not stated)"}, r"^shrimps?$|^penaeus monodon$", "shrimp/prawn"),
    ({"chicken meat", "poultry carcass", "poultry meat (type not stated)"}, r"\b(?:chicken|poultry) rins(?:e|ate)$", "carcass swab/rinse"), ({"liver tissue"}, r"^liver or brain$", "biopsy/tissue"), ({"biopsy/tissue"}, r"^spine$", "bone tissue"), ({"synovial/joint fluid"}, r"^joints?$", "sterile site specimen"),
    ({"swab (site not stated)"}, r"^swab - pig (?:feeder|toy)$|^swab sample from powdered infant formula factory$|^product-swab-non meat$", "environmental surface/swab"), ({"swab (site not stated)"}, r"^ano ?rectal swab$", "rectal/perianal swab"), ({"swab (site not stated)"}, r"^(?:cough|laryngeal) swab$", "respiratory swab"),
    ({"rectal/perianal specimen"}, r"^rektalabstrich$|^rectal swab\b|^anal swabs? from\b", "rectal/perianal swab"), ({"rectal/perianal specimen"}, r"\b(?:rectal|anal) ?/? ?absc?\b", "pus/abscess material"), ({"tracheal/bronchial specimen"}, r"\bendotrachi?e?al aspirate\b|^bronchoaspiration material$", "tracheal/bronchial aspirate"),
    ({"gut sample (material not stated)"}, r"^colon digestate$|^chicken intestinal concent$", "gut content"), ({"spring water"}, r"^hot spring$", "hot spring water"),
))
_OTHER_THAN_RECTAL = _rx(r"\bscreening[ _]other[ _]than[ _]rectal\b")


def _wrong_sample(row: Mapping[str, Any]) -> str | None:
    present, source, host = str(row.get("Sample_Type_SD") or ""), _bare(_text(row, "Isolation Source")), str(row.get("Host_SD") or "")
    if not present:
        return None
    if _OTHER_THAN_RECTAL.search(source):
        return ""
    if _MANY_SITES.search(source) and present != _SEVERAL and re.search(r"\b(?:swab|specimen)\b", present):
        return _SEVERAL
    if present == "carcass" and host in _CARCASS and str(row.get("Host_Health_State_SD") or "") != "diseased":
        return _CARCASS[host]
    if present == "meat (type not stated)" and (host == "Bos taurus" or source.startswith("animal-beefcattle-")):
        return "beef"
    if present == "surface water" and re.search(r"\bmarine\b", _text(row, _BROAD, _META)):
        return "seawater"
    if present == "wastewater" and source in {"", "wastewater"} and re.fullmatch(r"(?:urban |municipal |raw )?sewage", _bare(_text(row, _LOCAL)) or _bare(_text(row, _MEDIUM))):
        return "sewage"
    texts = [source, _bare(_text(row, _BROAD)), _bare(_text(row, _LOCAL)), _bare(_text(row, _MEDIUM)), _text(row, "Host")]
    for wrong, pattern, right in _WRONG_SAMPLES:
        if present in wrong and any(pattern.search(text) for text in texts if text):
            return right
    return None


# --- illnesses ----------------------------------------------------------------------------------------------------------
_ILL_SOURCE = _table((
    (r"^wound abscess$|\w/ ?absc?$", "abscess"), (r"^burns?(?: wounds?)?$", "burn"), (r"\bpressure (?:ulcers?|sores?)\b|\bdecubit\w+|\bbed ?sores?\b", "pressure ulcer"), (r"\bdiabetic foot\b", "diabetic foot"), (r"\bdiarrh?o?eal (?:stools?|f(?:a)?eces|(?:out|in)?patients?)\b", "diarrheal disease"), (r"\bpatients? with cholera\b", "cholera"),
    (r"^pharyn?gitis$|^pharyngotonsillitis$|^phg$", "pharyngitis"), (r"\bbacterial wilt\b", "bacterial wilt"), (r"\bwalnut blight\b|\bxoo infected leaves\b", "bacterial blight"), (r"\beczema\b|\bpododermatitis\b|\bgangrenous dermatitis\b|\bexudative dermatitis\b", "dermatitis"), (r"\bkeratitis\b", "keratitis"), (r"\bhordeolum\b", "eye infection"), (r"^scarlet fever$", "scarlet fever"),
    (r"^copd$", "chronic obstructive pulmonary disease"), (r"\bnecrotic enteritis\b", "necrotic enteritis"), (r"\bspondyloarthritis patients?\b", "arthritis"), (r"\bsclerosing cholangitis\b", "cholangitis"), (r"^cankerous wood$", "bacterial canker"), (r"^infected yolk$", "omphalitis"), (r"\bcystic fibrosis (?:isolate|patients?|lung infection)\b|^cf sputum$", "cystic fibrosis"),
))
_ILL_FIELDS = _table((
    (r"^hospital[- ]acquired infections?$", "healthcare-associated infection"), (r"^diarrh?o?ea$", "diarrheal disease"), (r"^lung infection$", "respiratory infection"), (r"^cystic fibrosis lung infection\b", "cystic fibrosis"), (r"^atopic dermatitis$", "atopic dermatitis"), (r"^mastiti?s$", "mastitis"), (r"^prosthetic joint infections?$|^pji$", "prosthetic joint infection"),
    (r"^liver abscess$", "liver abscess"), (r"^pneumonia$", "pneumonia"), (r"^urinary tract infections?$", "urinary tract infection"), (r"^decompensated cirrhosis$", "liver cirrhosis"), (r"^periodontitis$", "periodontal disease"), (r"^brucellosis$", "brucellosis"), (r"^walnut blight$", "bacterial blight"), (r"^bacterial wilt$", "bacterial wilt"),
))
_ILL_STATED = _table((
    (r"^(?:respiratory|obstructive lung disease)$", "respiratory disease"), (r"^ri$", "respiratory infection"), (r"^phar?yn?gitis$|^phg$", "pharyngitis"), (r"\bmoko'?s symptom\b|\bbacterial wilt\b", "bacterial wilt"), (r"^suh$|\bh(?:a)?emolytic ur(?:a)?emic syndrome\b", "hemolytic uremic syndrome"), (r"^hiv infected patient$", "HIV infection"), (r"^(?:oral tumou?r|oncology disease|cancer patient)$", "neoplasm/cancer"),
    (r"\bhordeolum\b", "eye infection"), (r"^infected yolk$", "omphalitis"), (r"^(?:brain|cerebral) trauma$", "traumatic brain injury"), (r"^fetus \(abortion\)$", "abortion/reproductive disorder"), (r"^caries ?\+$", "dental caries"), (r"^(?:intestinal )?metaplasia$", "intestinal metaplasia"), (r"^(?:neisseria )?gonorrhoeae(?: positive)?$", "gonorrhea"), (r"^scarlet fever$", "scarlet fever"),
    (r"\bkeratitis\b", "keratitis"), (r"^febrile neutropenia$", "hematologic disease"), (r"\bdecubit\w+|\bpressure ulcers?\b", "pressure ulcer"),
))
_WELL = _rx(r"\b(?:no|non|not|without|control|healthy|free|negative|normal|pre|vaccin\w+|model|synthetic|media|medium|suspected|adjacent|recovered)\b|\?")
_WRONG_ILLNESS = tuple((wrong, _rx(pattern), right) for wrong, pattern, right in (
    ({"gastroenteritis", "infectious disease"}, r"\bvibrio(?: \w+)? (?:gastroenteritis|infection)\b", "vibriosis"), ({"infectious disease"}, r"\bstreptococcus suis infection\b", "streptococcosis"), ({"infectious disease"}, r"\bcampylobacter \w+ infection\b", "campylobacteriosis"), ({"infectious disease", "diarrheal disease", "gastroenteritis"}, r"\benteroh(?:a)?emorrhagic e(?:\.|scherichia) ?coli\b", "Shiga toxin-producing Escherichia coli infection"),
    ({"infectious disease"}, r"\bmin+ingococcal\b", "meningococcal disease"), ({"meningitis"}, r"\bmeningococca?emia\b", "meningococcal disease"), ({"colitis"}, r"\bclostridi\w+ difficile colitis\b", "Clostridioides difficile infection"), ({"infectious disease"}, r"\bmycoplasma genitalium infection\b", "sexually transmitted infection"),
    ({"skin infection", "skin and soft tissue infection"}, r"^skin abscess(?:es)?$", "abscess"), ({"wound infection"}, r"\bsurgical (?:wound|site) infections?\b", "surgical site infection"), ({"colibacillosis"}, r"\bno colibacillosis\b", ""), ({"sinusitis"}, r"\b(?:not|no|non)[- ](?:chronic )?rhinosinusitis\b", ""), ({"diarrheal disease"}, r"\bpre-?diarrh\w+", ""), ({"cystic fibrosis"}, r"\bsynthetic cystic fibrosis\b", ""),
))


def _illness(row: Mapping[str, Any]) -> str | None:
    present, source, stated, organism = str(row.get("Host_Disease_SD") or ""), _bare(_text(row, "Isolation Source")), _text(row, "Host Disease"), str(row.get("Organism Name") or "")
    fields = [_bare(_text(row, name)) for name in ("Sample Type", "Isolation Site", _LOCAL, _MEDIUM, _BROAD)]
    if present:
        for wrong, pattern, right in _WRONG_ILLNESS:
            if present in wrong and any(pattern.search(text) for text in [stated, *(fields + [source] if not right else [])]):
                return right
        return None
    if str(row.get("Source_Category_SD") or "") not in {"Human", "Animal", "Plant", "Host type not stated"}:
        return None
    if stated and not _WELL.search(stated):
        if stated == "eod" and organism.startswith("Streptococcus agalactiae"):
            return "group B streptococcal infection"
        if stated == "sf" and organism.startswith("Streptococcus pyogenes"):
            return "scarlet fever"
        if label := _first(_ILL_STATED, stated):
            return label
    if _WELL.search(f"{source} {stated} {_text(row, 'Host Health State')}") or re.search(r"\bcoloni[sz]\w*|\bcarri\w+|\basymptomatic\b", f"{stated} {_text(row, 'Host Health State')}"):
        return None
    if _text(row, "Host") == "invasive pneumococcal disease":
        return "invasive pneumococcal disease"
    if re.search(r"\binfant\b|\bmonths? old\b", source):  # a description of the family, not of the sample
        return None
    return _first(_ILL_SOURCE, source) or next((label for field in fields if (label := _first(_ILL_FIELDS, field))), "") or None


# --- setting and body site ----------------------------------------------------------------------------------------------
_CLINICAL = _rx(r"^clinical(?: (?:isolate|specimen|sample)s?)?$|\bhuman infection\b|^inpatient samples?$|^patient(?: sample)?$")
_LOWER, _UPPER = "lower respiratory tract/bronch/pleural cavity", "nasal cavity/sinus/upper respiratory tract"
_SITES = {
    "tracheal/bronchial aspirate": _LOWER, "tracheal/bronchial specimen": _LOWER, "bronchoalveolar lavage fluid": _LOWER, "sputum": _LOWER, "nasal specimen": _UPPER, "nasal swab": _UPPER, "throat/oropharyngeal specimen": "nasopharynx/oropharynx", "throat/oropharyngeal swab": "nasopharynx/oropharynx", "respiratory specimen": "respiratory tract",
    "nasopharyngeal specimen": "nasopharynx/oropharynx", "sterile site specimen": "sterile body site", "cerebrospinal fluid": "sterile body site", "skin specimen": "skin/body surface", "wound/lesion specimen": "wound", "feces/stool": "gastrointestinal tract", "fecal swab": "gastrointestinal tract", "gut sample (material not stated)": "gastrointestinal tract",
    "gut content": "gastrointestinal tract", "cecal content": "gastrointestinal tract", "cecal sample (material not stated)": "gastrointestinal tract", "rectal/perianal swab": "rectum/perianal region", "urine": "urogenital tract", "genital/reproductive tract specimen": "urogenital tract", "cervical specimen": "urogenital tract",
    **{name: "organ/tissue site" for name in ("bone tissue", "placental/fetal tissue", "biopsy/tissue", "liver tissue", "lymph node", "brain tissue", "synovial/joint fluid", "peritoneal/ascitic fluid", "eye specimen", "ear specimen")},
}


def _setting(row: Mapping[str, Any]) -> str:
    label, group, sample, health = (str(row.get(name) or "") for name in ("Isolation_Source_SD", "Source_Category_SD", "Sample_Type_SD", "Host_Health_State_SD"))
    source, host = _bare(_text(row, "Isolation Source")), str(row.get("Host_SD") or "")
    if source.startswith("vadose zone seepage"):
        return "groundwater/subsurface"
    if label == "marine/coastal environment" and re.search(r"\bcontinental hydrothermal\b", _text(row, _BROAD)):
        return "geothermal/geologic environment"
    if label == "food/food product" and re.fullmatch(r"food|meat|freshwater food|food aliquot(?: \(chicken\))?", source):
        if host == "Gallus gallus":
            return "poultry meat/product"
        if host in {"Actinopterygii", "Decapoda", "Penaeus monodon"} or _text(row, "Host") == "aquatic products":
            return "seafood/aquatic food product"
    if label or not sample or sample.startswith("environmental ") or sample in {"air/aerosol", "dust"}:
        return ""
    if group == "Human":
        if health == "diseased" or any(_CLINICAL.search(_bare(_text(row, name))) for name in ("Sample Type", _BROAD, _LOCAL, _MEDIUM)):
            return "human clinical material"
        return "human non-clinical material" if health in {"healthy", "asymptomatic"} else "human material (clinical status not stated)"
    return {"Animal": "animal clinical material" if health == "diseased" else "animal-associated material", "Plant": "plant-associated material"}.get(group, "")


def correct(row: dict[str, Any], write: Callable[..., None], group_of: Callable[[str], str], category_of: Mapping[str, str]) -> None:
    sample = _wrong_sample(row) if str(row.get("Sample_Type_SD") or "") else _empty_sample(row) or None
    if sample is not None:
        write("Sample_Type_SD", sample, METHOD, group_of)
    present = str(row.get("Sample_Type_SD") or "")
    if (illness := _illness(row)) is not None:
        write("Host_Disease_SD", illness, METHOD)
        if illness and not str(row.get("Host_Health_State_SD") or ""):
            write("Host_Health_State_SD", "diseased", "named_illness")
        elif not illness and row.get("Host_Health_State_SD") == "diseased":
            write("Host_Health_State_SD", "", "missing")
    if present == "environmental surface/swab" and row.get("Host_Health_State_SD") in {"asymptomatic", "healthy"} and str(row.get("Source_Category_SD") or "") not in _BODY:
        write("Host_Health_State_SD", "", "missing")  # it is the patient of the room, not the surface
    if setting := _setting(row):
        write("Isolation_Source_SD", setting, METHOD)
        if category_of.get(setting):
            row["Source_Category_SD"], row["Source_Category_SD_Method"] = category_of[setting], "isolation_source"
    group, site = str(row.get("Source_Category_SD") or ""), str(row.get("Isolation_Site_SD") or "")
    if group not in _BODY:
        return
    if site and (sample == "" or sample == _SEVERAL):
        write("Isolation_Site_SD", "", "missing")
    elif sample and present in _SITES and site != _SITES[present] and (not site or sample == "sterile site specimen"):
        write("Isolation_Site_SD", _SITES[present], METHOD)
    elif not site and present in _SITES and present not in {"cerebrospinal fluid"}:
        write("Isolation_Site_SD", _SITES[present], METHOD)
    elif not site and sample == "wound exudate/discharge":
        write("Isolation_Site_SD", "wound", METHOD)
    elif not site and present == "pus/abscess material":
        disease = str(row.get("Host_Disease_SD") or "")
        if disease in {"abscess", "wound infection", "surgical site infection"}:
            write("Isolation_Site_SD", "abscess" if disease == "abscess" else "wound", METHOD)
