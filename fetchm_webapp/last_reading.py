"""Third part of the full screen: Claude's own reading of the 44,262 rare descriptions that only the smaller local model had read.

Read on 30 December 2026 (docs/FULL_SCREEN.md). The labels that were filled in were right almost everywhere; what was missing were
labels left empty because the word is misspelled, foreign, abbreviated or stands in another field. The tables below therefore fill
an empty label from the whole wording of one field, and short lists repair the few wrong ones.
"""

from __future__ import annotations

import re
from typing import Any, Callable, Mapping

from source_category import _text

METHOD = "full_screen"
_BROAD, _LOCAL, _MEDIUM = "Environment (Broad Scale)", "Environment (Local Scale)", "Environment Medium"
_BODY = {"Human", "Animal", "Host type not stated"}
_LOWER, _UPPER = "lower respiratory tract/bronch/pleural cavity", "nasal cavity/sinus/upper respiratory tract"


def _whole(rows: dict[str, str]) -> tuple[tuple[re.Pattern[str], str], ...]:
    return tuple((re.compile(rf"(?:{pattern})", re.I), label) for label, pattern in rows.items())


_SPECIMENS = _whole({
    "blood": r"bo+ld|blood ?\d*|sanguis|sera|human (?:blood|serum)|platelet[ _]concentrate|red cell bag",
    "cerebrospinal fluid": r"(?:human )?cer[eo]?bro ?spinal fluid|csf|lcr|spinal fluid",
    "pus/abscess material": r"(?:human )?pus|sanies|purulent abscess|abces|(?:as|abstrich|gewebe|wa|wip|punktat) absze\w*|absze\w*punktat|(?:abd|pelvic|perit)[ /]abs|rt lower quad abs",
    "gastric contents": r"vomitus|vomit\b.*|(?:bovine )?abomas\w+ contents?|c\d compartment fluid of stomach",
    "urine": r"(?:human )?urine|uri+ne(?: clean catch)?|csu|u (?:nephrostomy|cystoscopy)|cxurn",
    "feces/stool": r"feces?|feces from a healthy human donor|(?:[a-z]+ ){1,2}feces|agama drop+ings|feces ?of marine birds",
    "sputum": r"sputa(?: from patient)?", "bile": r"human bile|bilis|gb/fld", "semen": r"ejaculate|milt",
    "peritoneal/ascitic fluid": r"asite|aszitespunktat|(?:abd|pert)[ /]?(?:fld?|f)|(?:intra)?abdominal (?:fluid|liq|dialysate|punctate|dreinage)|isolate from abdominal dialysate|pe+ritoneal dialysate|punktat bauchh\w*hle|punctate (?:from the abdomen|abdominal cavity)|retroperitoneal fluid|peri fluid",
    "synovial/joint fluid": r"gelenkpunktat|knee fl", "pericardial fluid": r"liquor pericardii|pericard\.? fluid", "pleural fluid": r"(?:isolated from )?thorac(?:o)?centesis",
    "body fluid/aspirate (not specified)": r"punktat|punction|punctuation(?: sample)?|puncturesolution|body fl|bodily fluid|human fluid|effusion|asp\.fl|apirate|surg aspir|left shoulder asp|pancrea(?:tic fluid|s/fld)|pelvic(?:[ /]fld?| fluid| effusion)|human cyst fluid|scrotum fld|postoperative transudate|subcutaneous effusion",
    "wound exudate/discharge": r"exsudates?|wound secretion",
    "biopsy/tissue": r"gewebe|gew|human tissue|animal tissue|tis+ure? sample|tissue sample|biospsy\b.*|appendix wall|necrosectomy|necrotic material|parotidectomy|(?:glenoid|humeral) membrane\b.*|thyroid|parotid(?: gland)?|fascia(?: from patient following surgery)?|fascie|tendon(?: sheath)?|(?:pinna )?cartilage|cervical node|spinalcord|omentum",
    "bone tissue": r"(?:right |left |rt )?(?:mandible|maxilla|fibula|scapula|ischium|metatarsal|calcaneus|patella|talus|olecranon|acetabulum|manubrium|tibie|femora|sternum)(?: dist(?:al)?|, right|, left)?|distal (?:fibula|radius|phalanx)|humerus (?:distal|midshaft)|knogle|lumbar spine|free thoracic vertabra",
    "nasopharyngeal specimen": r"human nasopharynx", "nasal specimen": r"human nose|(?:pig )?(?:snout|nostrils)|nosal (?:cavity|flow)|rhinorrhea|blow ?hole(?: chuff)?|infraorbitalsinus|(?:.*\b)?choan(?:a|ae|as|al cleft)\b.*", "nasal swab": r"n\S{1,3}sesvaber",
    "throat/oropharyngeal specimen": r"fauces|human adenoid|adenoid|tonisil|troat|oropharnynges", "skin specimen": r"skin(?: microbiome)?|axil|armpit",
    "wound/lesion specimen": r"would|lesoin|(?:right shin )?blister|(?:primary )?chancre|bedsores?|pressure injury|scabs?|fish lesion", "wound/lesion swab": r"wundabstrich|frottis plaie\b.*", "swab (site not stated)": r"abstrich|svab|swaps|swab sample|tissue swab",
    "ear specimen": r"mittelohr|human earwax|otopyorrhea", "ear swab": r"(?:wa|wip|wundabstrich) ohr\b.*", "eye specimen": r"tear samples?|human eye discharge|lens material\b.*|lensectomy procedures|meibomian gland(?: content)?|scleral scarping|conjunctival sac",
    "respiratory specimen": r"ebus(?: sample \(resp\))?|(?:other )?respi(?: culture)?|resp(?: culture| cx)|re(?:pi|spi)(?:ra)?tory|lower resp|upper resp tract|(?:upper|lower) respir?ator(?:y)? tract|urt|pulmonary aspiration|laryngeal suction|whale breath chuff",
    "tracheal/bronchial specimen": r"protect\w+ specimen brush\w*|bron(?:coscopy)?|trakea|traqueostomy", "tracheal/bronchial aspirate": r"trach asp|bronw|br wash|tracheal bronhcial lavage sediment", "bronchoalveolar lavage fluid": r"bal ?\d*",
    "lung tissue": r"lunge?", "lymph node": r"l\.node|(?:submand(?:ibular)?|head|mesentery|pre-scapular) ln|mediastinal lymph node|sub-?mandibular ln", "brain tissue": r"cerebellum|cerebrum", "kidney tissue": r"kindney|kideny|kidney|fish kidney", "spleen tissue": r"slpeen",
    "gastric tissue/biopsy": r"(?:bovine )?abomas(?:um|al)|ventrikel", "rumen sample (material not stated)": r"cattle rumen", "cecal content": r"ce?acal content|caceal content", "gut content": r"luminal contents|gi content|appendix contents\b.*",
    "gut sample (material not stated)": r"il+eum|appendix|intestinal microflora; host|(?:small |camel )?(?:intest?ine|intesine|intenstine|intentine)(?: \(sm\))?|fish (?:gut|intestines)|shrimp intestine|tsetse gut|(?:o)?esophag(?:us|eal)(?: brush| brush sample| sample\b.*)?|human gut microbiota|digestion track",
    "vaginal swab": r"hvs", "vaginal specimen": r"human vaginal discharge", "urethral specimen": r"human urethral discharge|uretral(?: sample)?|uretra", "cervical specimen": r"cerivx", "genital/reproductive tract specimen": r"bartholin gland|geniral tract\b.*|testicle|testes|vulvar culture",
    "rectal/perianal specimen": r"rectaal|rectal screen(?:ing)?(?: ?\d\w*)?", "cloacal specimen": r"(?:iguana|skink|reptile) vent|clo(?:cae|acae)",
    "oral specimen": r"human oral(?: cavity)?|oral cavity|peridontal pocket|gumline|gums", "dental tissue/root canal": r"necrotic pulp samples|enamel caries\b.*|root caries",
    "medical device/catheter": r"central venous catheter tip|canule|catether|permacath|iud|hardware|hware|explant hardware|osteosynthesis material|scleral buckle|marcapasos|acetabular cup|femoral pin|(?:abdominal )?suture(?: material)?|abdominal mesh|alloplastic vascular graft|prothese|naso(?:gastric|jejunal) tube\w*|(?:white|purple|red|grey|hick brown) lumen|sonication\b.*|right (?:hip|knee joint) sonicate|(?:glenoid|humeral)(?: head| stem)? explant\b.*|contact lens|screw in right hip",
    "placental/fetal tissue": r"product of conception|(?:early-dead |non-hatched chicken |turkey |duck )?emb(?:ry|yr)os?|placental material", "hemolymph": r"hemoplymph\b.*|hemocoel\b.*", "mucus": r"coral mucus|mucus of\b.*", "milk": r"(?:bovine )?foremilk(?: of dairy cow)?|milk", "hair/wool": r"(?:sheep )?fleece",
    "clinical specimen (type not stated)": r"(?:surgical|surgery|chirurgical|clinica|medical|hospital) (?:specimen|sample|material)|surgical procedure specimen|surgical-site specimen|hospital patient sample|sample from patient\b.*|patient material",
    "animal feed": r"animal fodder|horse feed \(hay\)|hypro feeds", "honey/confectionery/sugar": r"honey|apis mellifera wild honey", "environmental surface/swab": r"drag ?sw(?:ab)?|sock sample|laying hen overshoe|cage equipment|transport container|udder cloth|swiffer\b.*|stall guaze",
})
_FOOD = _whole({
    "cheese": r"cheese(?: product)?|chesse|emmental|mozarella|robiola|formaggio di capra|cuajada fresca", "yogurt/fermented milk": r"kefir|labneh|(?:bulgarian )?yogh?ou?rt|yoghourt|shubat|(?:ethiopian )?ergo", "milk": r"milk|raw mik", "infant formula/milk powder": r"milk powder|infant (?:powder )?formula", "dairy product (type not stated)": r"dairy product|milk products?|milk or milk product",
    "egg": r"(?:chicken )?eggs?|omelett?e?|chicken eggshell surface", "chicken meat": r"cicken breast|chicekn breasts|chicen breast|wings? \(drum+ettes\)|wingettes and drummettes|(?:thighs|breast|breast tenders) \(blsl\b.*|(?:retail )?chicken meat", "edible offal": r"ch(?:ci|ic)ken gizzards|gizzards(?: and hearts)?", "chicken carcass": r"chicken carcass", "turkey meat": r"turkey (?:meat|schnitzel)", "duck/goose meat": r"roast duckling", "poultry meat (type not stated)": r"poultry meat",
    "beef": r"ground sirloin|oxtail|can of veal\b.*", "pork": r"pork(?: at retail outlet)?|porkchop|pre-(?:con|on)ditioning pork|char siu|pancetta|wiltshire cure", "sausage/processed meat": r"(?:home style )?weiners|braunsweiger|longaniza|boerewors|blackpudding|brat dogs|hot-dog|pork cured meat food product",
    "ready-to-eat/mixed food": r"lasagne|jambalaya|enchilada|croquette|gimbap|pot pie|nasi goreng|cole ?sl[ao]w|spring roll|dumpling \(pork stuffing\)|pork dumplings|vol-au-vent|alfredo fettuccine|chinese_cold_dishes|hommos", "cereal/flour/bakery product": r"flour|biscuit|frozen biscuits|ropy bread\b.*|chinese pancake|foods \(donut\)|dhal puri flatbread|careal", "sourdough/dough": r"sourdh?ough",
    "alcoholic beverage/ferment": r"(?:red |sweet white )?wine|cabernet sauvignon|merlot|grenache|pinotgris|viognier|sauvblanc|cider|makgeoll+i|pruno", "fermented vegetable/kimchi": r"kimchi|mukeunji|seokbakji|paojiao|fermented pickles|sunki|futsai", "fermented soybean/legume food": r"(?:japanese )?(?:fermented )?soybean paste|doubanjiang|kochujang|chungkukjang|fermented soybean(?: food)?\b.*bekang\)?", "fermented food (type not stated)": r"fermented (?:food|cereal)(?: product)?(?:\[ons:\d*\])?|(?:ethiopian )?kocho|kaburazushi|kabura-zushi",
    "fish": r"anchovy|cod|fish product|salted mackerel|tialapia|frozen hamachi kama collars|chilled sea pomfret|frozen (?:silver pomfret|round lake smelt|tinfoil barb|butter catfish pabda)|frz roter fusilier, iqf|butterfish|long baim|suriname mullet|shilago headles fish|dry (?:fish bombay duck|keski)\b.*|esomus swaison\b.*|mola ?\(rasbora\b.*|raw fish sample from turkey|tunisian_raw_spiced_sardines", "smoked fish/fish product": r"cold finfish smoked|cold smoked steelhead\b.*|kulin smoked|smoked salmon|kapchunka\b.*|baltic sprats\b.*",
    "shrimp/prawn": r"scampi|dried shrim|homogenised shrimp|penaeus vannamei|shrimp", "clam/mussel/scallop": r"smoked musssels", "squid/octopus/snail": r"periwinkle|frozen topshell|tunisian_dried_salted_octupus", "crab/lobster/crayfish": r"frozen snowcrab", "seafood (type not stated)": r"frozen mixed seaafood|aquatic animal",
    "sprouts": r"beansprouts", "cabbage/kale": r"cabbage", "carrot": r"carottes|sour carrot", "potato": r"frozen fries|french frie|frozen tater tot", "lettuce": r"lollo rosso", "herb": r"retail fresh sage", "spice/seasoning": r"kashmiri mirch|chillie powder for curries|ginger ground|(?:organic )?ground ginger", "vegetable (type not stated)": r"vegtable|vegetable sample|vegetables/fruits", "melon": r"rockmelon|pre-cut canteloupe|canteloupe chunks",
    "dried fruit": r"dried persimmon|food, dates", "mushroom": r"(?:whole )?dried black fung(?:us|i)\b.*", "honey/confectionery/sugar": r"panela|treacle \(rhumerie\)|gulab jamun", "ice cream/frozen dessert": r"semifreddo", "dietary supplement/probiotic": r"food additive \w.*|linex", "tea/coffee": r"awa-bancha|ishizuchi-kurocha", "animal feed": r"total mixed ration|cottonseed hulls|canola pellet",
})
_PLANT_FOOD = _whole({
    "rice": r"(?:boiled|white|broken|unpolished) rice|rice noodle\b.*|surface layer of rice grains", "bean/legume": r"canned peas|incompletely sterilized peas|(?:mao|spoiled) tofu|food poisoning \(tofu slices\)|bean products|beans \(foodborne isolate\)", "radish/beet/turnip": r"(?:canned|blackened) beets|dried radish", "cabbage/kale": r"(?:chopped|organic) kale|fresh cabbage|cabbage \(burst\)", "onion/garlic": r"(?:chopped|dried|rotten) onion|food poisoning \(onion slices\)",
    "herb": r"chopped parsley|fresh (?:aromatic )?herbs?|fresh mint|(?:basil \(import|rosemary \(iv gamma distribution)\)", "corn": r"corn meal|creamed corn|maize grains|corn \(foodborne isolate\)|corn spoilage sample", "potato": r"(?:shredded|mashed|fresh|organic) potatoes(?: \(burst\))?", "carrot": r"(?:fresh|pasteurized) carrot", "broccoli/cauliflower": r"organic broccoli slaw|food poisoning \(cauliflower\)|decaying broccoli",
    "lettuce": r"hearts of romaine(?:-organic)?|lettuce \(point of \w+\)", "spinach": r"spinach \((?:point of \w+|foodborne isolate|iv gamma distribution)\)", "leafy greens (other)": r"arugula \(iv gamma distribution\)|cooking greens", "sprouts": r"(?:.*\b)?microgreens?(?: mix)?|mung beansprouts", "dried fruit": r"dry apricot stick", "banana/plantain": r"banana fruits?", "apple": r"rotting apples?", "cereal/flour/bakery product": r"rice flour|apple strudel|wheatgrass powder",
    "ready-to-eat/mixed food": r"chili sin carne|fried rice or noodles samples|falafel|rice(?: with scampi|, chicken, shrimps)|pea soup(?:, fp)?", "pepper (fresh)": r"chili pepper \(foodborne isolate\)", "honey/confectionery/sugar": r"sunflower honey", "nut/seed butter": r"peanut sauce",
})
_ANIMAL_FOOD = _whole({
    "chicken meat": r"chicken (?:filet|cuts|hamburger|kebab|thighg|yaktori|tetrazzini|curry)|chicken \((?:chilled|split breasts|breaded cuttlets)\)|broiler (?:chicken cuts|leg)|(?:boiled|coocked) chi\w*ken|braised spicy chicken|boneless skinless chicken legs|chicken wingettes and drummettes", "edible offal": r"chicken (?:giblets|gizzards and hearts|hearts and gizzards)\b.*|poultry gizzards", "turkey meat": r"(?:gound|grount|lean|retaile[ds]) turkey|turkey patty",
    "beef": r"vacuum packed veal|bobby veal steak|vacuum_packed_beef|beef (?:carpaccio|surface)|steak", "lamb/goat meat": r"lamb (?:loin chop|patties|shoulder chop|broth)|sheep fat", "lung tissue": r"pig leung", "cecal sample (material not stated)": r"(?:bovine|pig|turkey|poultry) c[ea]+c(?:al|um)(?: sample)?", "gut sample (material not stated)": r"turkey merckel's diverticulum|poultry small intenstine", "oral specimen": r"porcine tongue",
    "egg": r"animal - chicken-egg|eggs from china|scrambled eggs|egg-powder", "skin specimen": r"pig \(body surface\)|broiler, neckskin|goat hides", "wound/lesion specimen": r"scabs from cattle\b.*", "fish": r"salted anchovy|chilled (?:hairtail|(?:ningde )?(?:large|small) yellow croaker)", "crab/lobster/crayfish": r"chilled swimming crab", "squid/octopus/snail": r"steamed conch|boiled squid|tenderized squid roll", "ready-to-eat/mixed food": r"tuna sandwich|risotto with shrimps|rice stew with chicken\b.*|chicken with chinese mushrooms|quinoa with chicken|assorted sub meats", "duck/goose meat": r"(?:roast|spiced) duck|duck chunks", "sausage/processed meat": r"processed meat|(?:poultry )?russian wors chicken", "placental/fetal tissue": r"animal - avian-yolk sac",
})
_FARM = _whole({
    "manure": r"(?:cattle |pig )?manure|slurry solids|chicken yard waste", "feces/stool": r"pig feces", "poultry litter/bedding": r"(?:.*\b)?(?:straw )?bedding(?: bovine\b.*)?|sawdust bed in a pigpen", "egg": r"shell egg|pecked egg", "pet food/treat": r"pig ear(?: slices)?", "sausage/processed meat": r"polony|processed pork meat food product", "pork": r"(?:raw )?pork meat", "chicken meat": r"prepared checken wing\b.*|modified atmosphere packaged chicken", "beef": r"modified atmosphere packaged veal mince",
    "animal feed": r"(?:farm animal |chicken farm |dairy farm |farm |stored )?feed(?: of swine farm| in (?:household|shop) environment)?|cage feed\b.*|(?:environment - )?fodder|forage|silage|grassilage|ensiled sorghum|total mixed ration\b.*|layer ration|lay pellets|beet pulp\b.*|soya bean meal|potato pulp for cattle feeding|animal feed\b.*",
    "dietary supplement/probiotic": r"(?:commercial farm-animal |lyophilized )?probiotic (?:product|preparation|powder|supplement)|dietary supplement", "wastewater": r"swine finishing facility waste", "industrial effluent/process water": r"infant formula consumer container rinse", "dust": r"particulate matters in swine house", "biopsy/tissue": r"dairy farm; cattle udder", "skin specimen": r"(?:slaughterhouse worker|milker's|workers'?) hands?|hand slaughter house worker",
})
_THING = re.compile(
    r"(?:.*\b)?(?:handles?|handle bar|wheels?|rack|cart|trays?|broom|mop|squeegee|thermometer|cage|crates?|chick box liner|(?:chick|chicken box) paper|transport (?:box|paper)|counter(?: ?top)?|(?:slaughter |poultry processing |hospital |medical )?equipment|freezer|cooler|baseboard|weighing (?:scale|machine)|utensil|blade|saw|slaughterhouse tool|bench|(?:chopping )?(?:block|board)|bandsaw|hopper|pallet jack|hand truck|gloves?|swiffer|"
    r"trolleys?|mattress|matress|curtain|bed(?:dings?| linen| remote| regulator| rail| bed)?|pillow|monitor(?: panel)?|drip ?stand|pole|defibrillator|buttons?|switches|keyboard|computer|door|drawer|furniture|cradle|armrest|chairs?|respirator|walker|tableware|table|fence|toilet seat|banister|coins?(?: in public use)?|door ?knob|shoes?|boots|overshoes|worker's sole|washing machine|patient file|record folder|work coat|clothes(?: of medical workers)?|smartphone)"
    r"(?:[ ,]+(?:facility|for slaughtering chicken|inside|outside|bottom|slicer|exterior|in (?:pack room|public use|greenhouse|production)|under rotator|\(gallus gallus\)|nurse a|[a-z]*_?[a-z]*_?bu))*(?: ?[#\d_/-]+\w*)?", re.I)
_NOT_THING = re.compile(r"\b(?:fermentation|straw|water|feed|meat|milk|dust|ham|soap|gel|effluent|sample from|media|medium|poultry cage|field|farm|biofilm|drains?|siphon|sheep|cattle|wastes?|floor|eggs?|litter|culture|table salt|table grapes|water table|stored|isolate|hands|swabs?|air|after|before)\b", re.I)
_THING_GROUPS = {"Farm and food production", "Healthcare environment", "Wastewater and engineered", "Environment type not stated"}


def _clean(value: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"\s*[\[(]?\b(?:envo|uberon|foodon|ncit|po|snomed)[\s:_]+\w+[\])]?", "", value, flags=re.I)).strip(" .;,\"")


def _find(table: tuple[tuple[re.Pattern[str], str], ...], text: str) -> str:
    return next((label for pattern, label in table if pattern.fullmatch(text)), "") if text and len(text) < 160 else ""


def _empty_sample(row: Mapping[str, Any]) -> str:
    group, source = str(row.get("Source_Category_SD") or ""), _clean(_text(row, "Isolation Source"))
    others = [_clean(_text(row, name)) for name in ("Sample Type", "Isolation Site", _BROAD, _LOCAL, _MEDIUM)]
    if group in _BODY:
        host = _text(row, "Host")
        stated = re.sub(r"^human ", "", host) if re.match(r"human (?:cerebrospinal fluid|blood|feces|stool|urine|sputum)$", host) else ""
        for text in [source, *others]:
            if label := _find(_SPECIMENS, text):
                return "" if label == "milk" and group != "Animal" else label
        return {"stool": "feces/stool", "feces": "feces/stool"}.get(stated, stated)
    if group == "Food":
        return _find(_FOOD, source) or _find(_FOOD, _clean(_text(row, "Submitted Food Product"))) or next((label for text in others if (label := _find(_FOOD, text))), "")
    if group == "Plant or plant food (not stated)":
        return _find(_PLANT_FOOD, source)
    if group == "Animal or animal food (not stated)":
        return _find(_ANIMAL_FOOD, source)
    if group == "Farm and food production" and (label := _find(_FARM, source)):
        return label
    if group in _THING_GROUPS and str(row.get("Isolation_Source_SD") or "") not in {"animal feed", "freshwater/inland water"} and len(source) < 80 and _THING.fullmatch(source) and not _NOT_THING.search(source):
        return "environmental surface/swab"
    return ""


# --- a few wrong labels ---------------------------------------------------------------------------------------------------
_WRONG = tuple((wrong, re.compile(pattern, re.I), right) for wrong, pattern, right in (
    ({"turkey meat"}, r"^turkey vulture$", ""), ({"gastric tissue/biopsy"}, r"^roots of coriandrum sativum$", "plant root"), ({"pus/abscess material"}, r"^type strain of mycobacteroides abscessus$", ""), ({"heart tissue"}, r"\bpineapple heart\b", "plant tissue"), ({"body fluid/aspirate (not specified)"}, r"^fluid pump$", "environmental surface/swab"),
    ({"bone tissue"}, r"^gelatin production company$", ""), ({"blood"}, r"^oral isolate$", "oral specimen"), ({"water"}, r"^human gut microbiota$", "gut sample (material not stated)"), ({"cervical specimen"}, r"^sous cutan\S* cervical$", "biopsy/tissue"),
    ({"meat (type not stated)"}, r"^(?:bovines? meat|calve,? meat)$", "beef"), ({"meat (type not stated)"}, r"^porc meat$", "pork"), ({"skin specimen"}, r"^fish lesion$", "wound/lesion specimen"),
))


def _wrong_sample(row: Mapping[str, Any], present: str) -> str | None:
    source, others = _clean(_text(row, "Isolation Source")), [_clean(_text(row, name)) for name in (_BROAD, _LOCAL, _MEDIUM)]
    return next((right for wrong, pattern, right in _WRONG if present in wrong and any(pattern.search(text) for text in [source, *others] if text)), None)


_PLACE_WORDS = re.compile(
    r"\b(?:river|creek|stream|bay|lake|estuary|harbou?r|cave|canyon)[ -]?mouth\b|\bmouth of (?:the|a)\b|\bhorse ?tooth reservoir\b|\b(?:at the )?foot of (?:the|a) (?:hill|mountain|glacier|volcano|cliff)\b|\bfoot (?:platform|panel|spa|pla\w*)\b|\bmushroom foot\b|\b(?:rack|table|spinner|front|rear) legs?\b|\b(?:right|left) legs? of\b|"
    r"\bleg press\b|\bbreast (?:pump|milk thawer)\b|\bbone factor\w+\b|\bfuel bladder\b|\bwhole round (?:large mo\w*|big ?eye)\b|\babscess\w* strain\b", re.I)
_PLACE_GROUPS = {"Natural environment", "Farm and food production", "Healthcare environment", "Wastewater and engineered", "Environment type not stated", "Food"}


def _wrong_site(row: Mapping[str, Any]) -> bool:
    """A word for a place or a thing (river mouth, foot of the hill, table leg) that was read as a part of the body."""
    return str(row.get("Source_Category_SD") or "") in _PLACE_GROUPS and bool(_PLACE_WORDS.search(_text(row, "Isolation Source", _BROAD, _LOCAL, _MEDIUM, "Sample Type")))


# --- hosts ------------------------------------------------------------------------------------------------------------------
_HOSTS = {"leucaena sp.": ("Leucaena", "3865"), "canis lupus domesticus": ("Canis lupus familiaris", "9615")}
HOST_TAXIDS = {label: taxid for label, taxid in _HOSTS.values()}
_DISH = re.compile(r"\b(?:sandwich|burrito|corn chips|clean ?room)\b", re.I)


def read_host(row: Mapping[str, Any], present: str) -> str:
    host, source = _text(row, "Host"), _text(row, "Isolation Source")
    if host in _HOSTS:
        return _HOSTS[host][0]
    if present == "Zea mays" and re.search(r"\bcorn(?:ed)? beef\b", source) or present == "Meleagris gallopavo" and re.search(r"\bbeef sausage sample from turkey\b", source):
        return "Bos taurus"
    return ""


def no_host(row: Mapping[str, Any], present: str) -> bool:
    """A dish of several foods, a clean room named after a facility, or grass grown for cats."""
    source = f"{_text(row, 'Isolation Source')} {_text(row, _BROAD, _LOCAL)}"
    return not _text(row, "Host") and (present in {"Triticum", "Triticum aestivum", "Zea mays", "Oryza sativa", "Hydra"} and bool(_DISH.search(source)) or present == "Felis catus" and "cat grass" in source)


# --- illnesses ----------------------------------------------------------------------------------------------------------------
_ILLNESSES = _whole({
    "cystic fibrosis": r"cystic fribosis", "endophthalmitis": r"endoph?thal?mitis", "Lyme disease": r"borreliosis lyme|lyme borreliosis", "skin and soft tissue infection": r"cel+ulitis", "sepsis/bacteremia": r"(?:septic|infectious) shock", "toxic shock syndrome": r"tss,? ?cel+ulitis", "nocardiosis": r"nocardiosis\b.*", "bacterial vaginosis": r"vaginosis",
    "diabetes mellitus": r"diabetic (?:ketoacidosis|coma)|type ?(?:2|ii) diabetes(?: mellitus)?|diabetes mellitus with poor glycemic control", "rickettsiosis": r"(?:rocky mountain|flea-borne|mediterranean) spotted fever", "shigellosis": r"shihelosis", "colibacillosis": r"collibacil+osis", "pharyngitis": r"pharyngitis", "tonsillitis": r"tonsil+itis", "gonorrhea": r"disseminated gc", "coronary artery disease": r"isch(?:a)?emic heart disease",
    "stroke/cerebrovascular disease": r"cerebral (?:infarct\w*|h(?:a)?emorrhage|h(?:a)?ematoma)|post(?:erior)? circulation stroke|h(?:a)?emorrhagic stroke", "chronic obstructive pulmonary disease": r"pulmonary disease, chronic obstructive|chronic obstructive disease of (?:the )?lungs?", "tuberculosis": r"tb case|tuberculoma", "injury": r"injur(?:y|ies)", "traumatic brain injury": r"head (?:trauma|injury)", "urethritis": r"uritritis", "pancreatitis": r"(?:acute |chronic )?pancreatitis",
    "chronic kidney disease": r"(?:hepatitis c, )?chronic kidney disease", "respiratory disease": r"interstitial (?:lung|pulmonary) disease", "pyometra": r"pyometra and cystitis",
})
_NOT_ILL = re.compile(r"no|no diarrh(?:o)?ea|pathology was unable to find\b.*", re.I)


def correct(row: dict[str, Any], write: Callable[..., None], group_of: Callable[[str], str], sites: Mapping[str, str]) -> None:
    present = str(row.get("Sample_Type_SD") or "")
    sample = _wrong_sample(row, present) if present else _empty_sample(row) or None
    if sample is not None:
        write("Sample_Type_SD", sample, METHOD if sample else "missing", group_of)
        present = sample
        if sample and str(row.get("Source_Category_SD") or "") in _BODY and not str(row.get("Isolation_Site_SD") or "") and sites.get(sample):
            write("Isolation_Site_SD", sites[sample], METHOD)
    site, source = str(row.get("Isolation_Site_SD") or ""), _text(row, "Isolation Source")
    if site and _wrong_site(row):
        write("Isolation_Site_SD", "", "missing")
    elif site == "urogenital tract" and present == "feces/stool" and re.search(r"^f(?:a)?ecal samples? from\b.*\b(?:infant|baby|newborn)\b", source):  # "…, vaginal delivery" is the birth, not the site
        write("Isolation_Site_SD", "gastrointestinal tract", METHOD)
    stated = _clean(_text(row, "Host Disease"))
    if str(row.get("Source_Category_SD") or "") in _BODY | {"Plant"} and stated and not str(row.get("Host_Disease_SD") or "") and (illness := _find(_ILLNESSES, stated)) and not re.search(r"\b(?:fleas?|ticks?|felis orientis)\b", source):
        write("Host_Disease_SD", illness, METHOD)
        if str(row.get("Host_Health_State_SD") or "") in {"", "healthy"}:
            write("Host_Health_State_SD", "diseased", "named_illness")
    elif row.get("Host_Health_State_SD") == "diseased" and not str(row.get("Host_Disease_SD") or "") and _NOT_ILL.fullmatch(stated) and not _text(row, "Host Health State"):
        write("Host_Health_State_SD", "", "missing")
