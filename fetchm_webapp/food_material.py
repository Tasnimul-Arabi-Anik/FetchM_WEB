"""The food a sample was, by commodity: "chicken thighs" is chicken meat, "romaine hearts" is lettuce."""

from __future__ import annotations

import re
from functools import lru_cache

_CUT = (
    r"(?:meats?|breasts?|wings?|thighs?|legs?|drum ?sticks?|drumettes?|ground|comminuted|minced?|mince|parts?|cuts?|cutlets?|nuggets?|tenders?|tenderloins?|fillets?|filets?|steaks?|chops?|ribs?|loins?|shoulders?|"
    r"butts?|bellies|belly|trim(?:mings?)?|roasts?|patt(?:y|ies)|burgers?|hamburgers?|necks?|skins?|frames?|mechanically separated|nrte|raw|retail|frozen|boneless|bone-?in|whole birds?|quarters?|halves|kebabs?|"
    r"kabobs?|products?|shank|brisket|sirloin|round|chuck|variety|feet|foot|paws?|tails?|intact|non-?intact|ready to cook|stew|cubes?|strips?|slic\w+|marinat\w+)"
)
_OFFAL = re.compile(r"\b(?:livers?|hearts?|gizzards?|giblets?|kidneys?|tripe|chitterlings?|chitlins|offals?|tongues?|sweetbreads?|lungs?|spleens?|intestines?|ears?|snouts?|blood)\b")

_ANIMALS = (
    ("chicken", r"chickens?|broilers?|hens?|poussin|chiken"), ("turkey", r"turkeys?(?! burger king)"), ("duck/goose", r"ducks?|goose|geese"),
    ("beef", r"beef|cattle|cows?|bovine|veal|calf|hamburger|steers?|heifers?"), ("pork", r"pork|pigs?|swine|hogs?|sows?|ham|bacon"),
    ("lamb/goat", r"lambs?|sheep|mutton|goats?|ovine|caprine"), ("game/other", r"venison|deer|bison|buffalo|rabbits?|horse|kangaroos?|quails?|pheasants?|ostrich|elk|boar|camel|alligator|frogs?(?: legs)?|turtles?"),
    ("poultry", r"poultry|avian|birds?"),
)
_ANIMALS = tuple((name, re.compile(rf"\b(?:{words})\b")) for name, words in _ANIMALS)
_MEAT_LABEL = {
    "chicken": "chicken meat", "turkey": "turkey meat", "duck/goose": "duck/goose meat", "beef": "beef", "pork": "pork", "lamb/goat": "lamb/goat meat",
    "game/other": "game/other meat", "poultry": "poultry meat (type not stated)",
}
_CUTS = re.compile(rf"\b{_CUT}\b")

# Prepared foods and products first, plain commodities after them.
_FOODS = (
    ("infant formula/milk powder", r"\binfant (?:formula|milk|cereal)|\bpowdered (?:infant|milk)|\bmilk powder|\bdr(?:y|ied) milk|\bpowdered formula|\bbaby formula|\bwhey powder|\bskim(?:med)? milk powder|\bpif\b"),
    ("pet food/treat", r"\bpet (?:food|treat|chew)s?\b|\b(?:dog|cat) (?:food|treat|chew)s?\b|\bpig ears?\b(?=.*(?:treat|dog|pet))|\brawhide|\bkibble|\bbully stick|\braw pet"),
    ("animal feed", r"\bfeeds?\b(?! ?lot)|\bfeed ?stuffs?\b|\bfodder\b|\bforage\b|\bsilages?\b|\bhay\b|\balfalfa (?:hay|meal)|\b(?:fish|bone|feather|blood|meat|soybean|soy|rapeseed|canola|cottonseed|poultry|by-?product)(?: and bone)? meals?\b|\bconcentrates? for\b|\bpremix"),
    ("dietary supplement/probiotic", r"\bprobiotics?\b|\bdietary supplements?\b|\bsupplements?\b|\bcapsules?\b|\bkratom\b|\bprotein powder|\bnutritional\b|\bherbal (?:product|medicine)|\bmoringa\b"),
    ("ice cream/frozen dessert", r"\bice ?-?cream\w*|\bfrozen (?:dessert|yogurt)|\bgelato|\bpopsicle|\bsorbet"),
    ("cheese", r"\bchee?ses?\b|\bqueso\b|\bcheddar|\bmozzarella|\bbrie\b|\bcamembert|\bgouda|\bparmesan|\bricotta|\bfeta\b|\bquesillo|\bcheese ?(?:rind|curd|brine)|\bpaneer|\bkashk|\bcasar"),
    ("yogurt/fermented milk", r"\byog[h]?urts?\b|\bkefir\b|\bkoumiss|\bfermented (?:\w+ )?milks?|\bbutter ?milk|\bsour (?:milk|cream)|\bdahi\b|\bcurds?\b|\blassi|\bairag|\bcultured (?:milk|dairy)|\bleben|\bqula|\bkurut|\bvillisukka|\bsour dairy"),
    ("butter/cream", r"\bbutter\b(?<!peanut butter)(?<!nut butter)(?<!almond butter)|\bcream\b(?! cheese)|\bghee\b"),
    ("egg", r"\beggs?\b|\begg ?(?:shells?|yolks?|whites?)|\balbumen|\byolk"),
    ("sausage/processed meat", r"\bsausages?\b|\bsalami|\bpepperoni|\bfrank(?:s|furters?)\b|\bhot ?dogs?|\bham\b|\bbacon\b|\bchorizo|\bdeli meat|\bluncheon|\bjerky|\bcured|\bprosciutto|\bbologna|\bpastrami|\bbiltong|\bmortadella|\bham(?:s|on)\b|\bpat[eé]\b|\bcooked meat|\bsmoked meat|\bcharcuterie|\bnham\b"),
    ("smoked fish/fish product", r"\bsmoked (?:salmon|fish|trout|mackerel)|\bsurimi|\bfish ?(?:sauce|cake|ball|paste|sausage)s?|\bcaviar|\broe\b(?! deer)|\bfermented (?:fish|shrimp|seafood)|\bjeotgal|\bdried (?:fish|squid|shrimp)|\bsushi|\bsashimi|\bcold-smoked|\blox\b"),
    ("nut/seed butter", r"\b(?:pea ?nut|almond|cashew|nut|seed|sunflower|soy ?nut|sesame) ?butter|\btahini|\bhalva\w*|\bhummus"),
    ("fermented vegetable/kimchi", r"\bkimchi\w*|\bsauerkraut|\bpickle\w*|\bpickled\b|\bpaocai|\bsuan ?cai|\bfermented (?:\w+ )?(?:vegetables?|cabbage|mustard|cucumbers?|olives?|peppers?|radish|bamboo|plant)|\btable olives?|\bsuancai|\bjiangshui"),
    ("sourdough/dough", r"\bsour ?-?doughs?\b|\bdoughs?\b|\bleaven"),
    ("fermented soybean/legume food", r"\bnatto|\btempeh?|\bmiso\b|\bdoenjang|\bcheonggukjang|\bgochujang|\bsoy ?(?:bean)? ?(?:sauce|paste)|\bdouchi|\bmeju|\bfermented (?:soy\w*|beans?|locust)|\bstinky tofu|\bsufu\b|\bfuru\b|\bdawadawa|\bthua nao"),
    ("alcoholic beverage/ferment", r"\bwines?\b|\bbeers?\b|\bale\b|\blager\b|\bsake\b|\bbai ?jiu|\bliquors?\b(?! cerebro)|\bdaqu\b|\bjiuqu|\bmakgeolli|\bcider|\bbrewer\w*|\bbrewing|\bfermented grains?|\bmash\b|\bpit mud|\bmust\b|\btequila|\bmezcal|\bpulque|\bmead\b|\bnuruk|\bhuangjiu|\bjiupei|\bkoji\b"),
    ("vinegar", r"\bvinegars?\b"), ("kombucha", r"\bkombucha|\bscoby\b"),
    ("fermented food (type not stated)", r"\bferment(?:ed|ing|ation)\b"),
    ("juice/soft drink", r"\bjuices?\b|\bsmoothies?\b|\bsoft drink|\bsoda\b(?! lake| ash)|\bcoconut water|\bnectar drink|\bbeverages?\b|\bdrinks?\b"),
    ("tea/coffee", r"\bteas?\b(?! (?:garden|plant|tree|soil|field|plantation))|\bcoffee\b|\bmatcha"),
    ("sprouts", r"\bsprouts?\b(?<!brussels sprouts)|\bsprouted\b|\bmicro ?greens?"),
    ("spice/seasoning", r"\bspices?\b|\bpaprika|\bcumin\b|\bblack pepper|\bwhite pepper|\bpepper powder|\bchil[il]i? powder|\bcurry|\bturmeric|\boregano|\bcinnamon|\bpepper ?corn|\bginger powder|\bseasoning|\bcardamom|\bnutmeg|\bfennel seed|\bcoriander (?:seed|powder)|\bdried (?:pepper|herb|chili)\w*|\bsalt\b(?= sample|$)|\bcelery seed|\bmustard (?:seed|powder)|\bcapsicum powder|\bred pepper powder"),
    ("herb", r"\bcilantro|\bcoriander|\bbasil\b|\bparsley|\bmint\b|\bdill\b|\bthyme\b|\bherbs?\b|\bchives?\b|\brosemary|\bmarjoram|\bculantro|\blemon ?grass|\bpapalo|\bepazote"),
    ("lettuce", r"\blettuces?|\bromaine|\biceberg\b"), ("spinach", r"\bspinach"), ("cabbage/kale", r"\bcabbages?|\bkale\b|\bcollard|\bbok ?choy|\bbrussels? sprouts?|\bpak ?choi"),
    ("leafy greens (other)", r"\bperilla lea(?:f|ves)\b|\bleafy|\bgreens\b|\bsalads?\b|\barugula|\bendive|\bwatercress|\bchard\b|\bspring mix|\bamaranth|\bescarole|\bradicchio|\bmustard green"),
    ("broccoli/cauliflower", r"\bbroccoli|\bcauliflower"), ("tomato", r"\btomato(?:es)?\b"), ("cucumber", r"\bcucumbers?\b"), ("avocado/guacamole", r"\bavocados?\b|\bguacamole"),
    ("pepper (fresh)", r"\bpeppers?\b|\bjalap\w+|\bserrano|\bhabanero|\bcapsicum\b|\bchil[il](?:es?|is?|ies)?\b|\bpoblano"),
    ("onion/garlic", r"\bonions?\b|\bscallions?\b|\bgarlic|\bleeks?\b|\bshallots?"), ("carrot", r"\bcarrots?\b"), ("potato", r"\bpotato(?:es)?\b|\bfrench fries"), ("celery", r"\bceler(?:y|iac)\b"),
    ("squash/pumpkin", r"\bsquash|\bzucchini|\bpumpkins?|\bgourds?|\bloofah|\bcourgette"), ("radish/beet/turnip", r"\bradish\w*|\bbeets?\b|\bbeetroots?|\bturnips?"), ("eggplant", r"\beggplants?|\baubergine|\bbrinjal"),
    ("corn", r"\b(?:sweet)?corns?\b(?! (?:soil|field|root|stover|rhizosphere))|\bmaize\b(?! (?:soil|field|root))"),
    ("mushroom", r"\bmushrooms?\b|\benoki|\bshiitake|\bportabell\w*"),
    ("melon", r"\bmelons?\b|\bcantaloupes?\b|\bwater ?melons?|\bhoneydew"), ("papaya", r"\bpapayas?"), ("mango", r"\bmango(?:e?s)?\b"), ("berry", r"\b(?:straw|blue|black|rasp|cran|goji |mul)?berr(?:y|ies)\b"),
    ("grape/raisin", r"\bgrapes?\b|\braisins?"), ("apple", r"\bapples?\b(?! island)"), ("citrus fruit", r"\bcitrus|\blemons?\b|\blimes?\b(?! ?stone)|\boranges?\b(?! (?:mat|circle|microbial))|\bgrapefruit|\bmandarin"),
    ("stone fruit", r"\bpeach\w*|\bplums?\b|\bcherr(?:y|ies)\b|\bnectarines?|\bapricots?"), ("banana/plantain", r"\bbananas?|\bplantain"), ("coconut", r"\bcoconuts?"), ("dried fruit", r"\bdried (?:fruit|fig|date|apricot)s?|\bfigs?\b|\bdates\b"),
    ("fruit (type not stated)", r"\bfruits?\b(?! ?fl)|\bpineapples?|\bkiwi\w*|\bpears?\b|\bpomegranates?|\bguava|\bjack ?fruit|\blychee|\bpersimmon"),
    ("tree nut", r"\balmonds?|\bcashews?|\bpistachios?|\bwalnuts?|\bpecans?|\bhazel ?nuts?|\bmacadamia|\bpine nuts?|\bchestnuts?|\btree nuts?|\bnuts?\b"), ("peanut", r"\bpea ?-?nuts?\b|\bground ?nuts?\b"),
    ("edible seed", r"\bsesame|\bchia\b|\bflax ?seed|\bsunflower|\bpoppy|\bhemp seed|\bpumpkin seed|\bpsyllium"),
    ("rice", r"\brice\b"), ("cereal/flour/bakery product", r"\bflours?\b|\bwheat\b|\bbread\w*|\bcereals?\b|\bcakes?\b|\bcookies?\b|\bpasta|\bnoodles?|\boats?\b|\bbarley|\brye\b|\bgrains?\b|\bbakery|\bbaked|\bgranola|\btortilla|\bcrackers?|\bpastry|\bsorghum|\bmillet|\bquinoa|\bbran\b|\bstarch|\bmalt\b"),
    ("bean/legume", r"\bbeans?\b|\bsoy\w*|\btofu\b|\blentils?|\bchick ?peas?|\bpeas?\b|\blegumes?|\bmung|\bfalafel|\blupin"),
    ("honey/confectionery/sugar", r"\bhoney\b(?! ?bee)|\bchocolates?|\bcocoa|\bcand(?:y|ies)\b|\bconfection\w*|\bsugars?\b(?! ?(?:beet|cane))|\bsyrups?|\bmarshmallow|\bcaramel"),
    ("vegetable (type not stated)", r"\bvegetables?\b|\bveggies?|\bproduce\b|\bokra|\basparagus|\bartichoke|\bfresh-?cut"),
    ("shrimp/prawn", r"\bshrimps?\b|\bprawns?\b|\blitopenaeus|\bpenaeus"), ("crab/lobster/crayfish", r"\bcrabs?\b|\bcrab ?meat|\blobsters?|\bcray ?fish|\bcrawfish|\bkrill"),
    ("oyster", r"\boysters?\b|\bcrassostrea"), ("clam/mussel/scallop", r"\bclams?\b|\bmussels?\b|\bscallops?|\bcockles?|\bbivalves?|\bruditapes"), ("squid/octopus/snail", r"\bsquids?|\boctopus|\bcuttle ?fish|\bsnails?|\babalone|\bconch|\bescargot|\bsea cucumber|\bsea urchin"),
    ("fish", r"\bfish(?:es)?\b|\bsalmons?\b|\btuna|\btilapia|\bcat ?fish|\btrout|\bcods?\b|\bcarps?\b|\bsea ?bass|\bmackerel|\bherring|\bsardines?|\banchov\w+|\beels?\b|\bswai\b|\bbasa\b|\bsnapper|\bhalibut|\bpollock|\bmahi|\bcroaker|\bsea ?bream|\byellowtail|\bgrouper|\bpangasius|\bmonkfish|\bflounder|\bescolar|\bfillets?\b"),
    ("seafood (type not stated)", r"\bsea ?foods?\b|\bshell ?fish|\bmoll?us[ck]s?|\bcrustaceans?|\baquatic (?:food|product)"),
    ("ready-to-eat/mixed food", r"\bready[- ]to[- ]eat|\brte\b|\bsandwich\w*|\bpizza|\bmeals?\b|\bsoups?|\bsauces?|\bdips?\b|\bsalsa|\bdeli\b|\bdish\b|\bsnacks?|\bdressing|\bmayonnaise|\bburritos?|\bdumplings?|\bpudding|\bcooked|\bcatering|\bmulti-?ingredient|\bprepared|\bwraps?\b|\bspreads?\b|\bstuffing"),
    ("meat (type not stated)", r"\bmeats?\b|\bminced?\b|\bburgers?|\bpatt(?:y|ies)\b|\bsteaks?|\bkebabs?|\bcarne\b"),
    ("dairy product (type not stated)", r"\bdairy (?:product|food)s?\b|\bdairy\b(?! (?:cow|cattle|farm|calf|goat|manure|barn|facility|plant|effluent))|\bwhey\b"),
)
_FOODS = tuple((label, re.compile(pattern)) for label, pattern in _FOODS)
_PRODUCTS_BEFORE_MEAT = 19  # up to fermented food


_DISH_SALAD = re.compile(r"\b(?:chicken|turkey|tuna|egg|ham|crab|shrimp|seafood|potato|pasta|macaroni|rice|bean) salad\b")


@lru_cache(maxsize=100_000)
def food_material(text: str) -> str:
    """The commodity one cleaned text names, for a sample already known to be food."""
    text = re.sub(r"\begg plants?\b", "eggplant", text)
    if re.search(r"\bcotton ?seed\b.*\bmeal\b", text):
        return "animal feed"
    if _DISH_SALAD.search(text):
        return "ready-to-eat/mixed food"
    animal = next((name for name, pattern in _ANIMALS if pattern.search(text)), "")
    if animal and not re.search(r"\bsoil\b", text) and re.search(r"\bcarcass\w*|\bcarcacess?\b|\bcarcase", text):
        return f"{animal} carcass" if animal in {"chicken", "turkey", "beef", "pork", "poultry"} else "carcass"
    for index, (label, pattern) in enumerate(_FOODS):
        if index == _PRODUCTS_BEFORE_MEAT and re.search(r"\bmilk\b(?! ?(?:fish|thistle|chocolate))", text) and not re.search(r"\b(?:almond|soy|oat|coconut|rice|nut)\b", text):
            return "milk"
        if index == _PRODUCTS_BEFORE_MEAT and animal and not re.search(r"\b(?:cat|craw|cray)fish\b", text):
            if _OFFAL.search(text) and not re.search(r"\blegs?\b|\bbreast", text):
                return "edible offal"
            if _CUTS.search(text) or not re.search(r"\b(?:pizza|soup|salad|sandwich|meal|dish|rice|noodle|pasta)\b", text):
                return _MEAT_LABEL[animal]
        if pattern.search(text):
            return label
    return ""


FOOD_LABELS = sorted({"milk"} | {label for label, _ in _FOODS} | set(_MEAT_LABEL.values()) | {"edible offal", "carcass"} | {f"{a} carcass" for a in ("chicken", "turkey", "beef", "pork", "poultry")})
MEAT_LABELS = sorted(set(_MEAT_LABEL.values()) | {"meat (type not stated)"})
