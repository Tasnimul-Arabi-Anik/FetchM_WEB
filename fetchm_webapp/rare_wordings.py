"""Rare wordings read one by one on 29 December 2026: shortened, foreign and misspelled names of specimens and illnesses.

Each is used by five genomes or fewer. They only fill an empty label and never replace one (docs/FULL_SCREEN.md).
"""

from __future__ import annotations

import re
from typing import Any, Callable, Mapping

from source_category import _text

METHOD = "rare_wording"
_rx = lambda pattern: re.compile(pattern, re.I)
_BODY = {"Human", "Animal", "Host type not stated"}
_LIVING = _rx(r"\b(?:insects?|larvae?|beetles?|flea?s?|fly|flies|ticks?|mosquito\w*|nematodes?|worms?|colony|farms?|hatchery|facility|(?:cell|drosophila|mosquito) line|vaccine|mice|mouse|culture|plate|agar|experiment|conjugation|poisoning|environment\w*|room|ward|unit|department|surveillance)\b")

_BODY_SAMPLES = tuple((_rx(pattern), label) for pattern, label in (
    (r"^(?:puss|abdominal cavity apostem|perit abs|biloma)\b", "pus/abscess material"),
    (r"\bbronko ?alveol\w* lavage\b|^bronchoalv\w* lav\w*$", "bronchoalveolar lavage fluid"),
    (r"\bbronhiaspiraat\b|\baspiraat bij intubatie\b|\bsuctioned material from the airways\b", "tracheal/bronchial aspirate"),
    (r"^(?:endotrachael\w*|trach site|tracheostoma|windpipe|secretion from the trachea branch|bronchus|bronchioles)$", "tracheal/bronchial specimen"),
    (r"\bnasopharygeal\b|\bnasopharingal\b|\bnasopharnyx\b", "nasopharyngeal specimen"), (r"\boralpharyngeal\b|^larynx$|^epiglottis$", "throat/oropharyngeal specimen"),
    (r"^corn(?:i)?al scraping$|\bconjonctiv\w*|^conjunctivis\b|^intraocular$", "eye specimen"), (r"^(?:earduct smear|right ear of the patient pet dog|ear of cat|earwax|aear)$", "ear specimen"),
    (r"^(?:erythrocytes|neonatal ?blood|mouse blood\w* sample|hemoculture\w*)$", "blood"), (r"^(?:sput[ae]m\b.*|sputm)$", "sputum"), (r"^(?:uroculture|urinairy)$", "urine"), (r"^spermoculture$", "semen"), (r"^aminotic\b", "amniotic fluid"),
    (r"^(?:human wound|abd woundd|crush ?wound|warwound\b.*|ulcerated \w+(?: \w+)?|vascular ulcera|ulcerations? from\b.*|burn smear|infected (?:nail well|finger))$", "wound/lesion specimen"),
    (r"^(?:peri ?rec|per ?i?t?rectal|peritrectal|ano ?rectal)$", "rectal/perianal specimen"), (r"^vomit\b", "gastric contents"), (r"^(?:liquor ?pericardii|hydropericardium|pericard|pericardial (?:infusion|cavity))$", "pericardial fluid"), (r"^pleural tap$", "pleural fluid"),
    (r"^(?:abdom\w* (?:cavity )?(?:fluid|liquid)|fluid abdomen|other liquid abdomen|ac tap|intra ?abdominal fluid)$", "peritoneal/ascitic fluid"),
    (r"^(?:articular liquid|right hip fluid|periprosthetic liquid|other right hip asp|lt knee aspiration|hip punction|punctate from hip|pannus joint)$", "synovial/joint fluid"),
    (r"^(?:bone ?marrow|marrow|pig marrow)$", "bone marrow"), (r"^(?:chicken liver|food pig liver|elephant vf l?liver)$", "liver tissue"), (r"^(?:lymphaden|lynpe node|swine limph node|mesenteric (?:nodes|linfnodes)|lymphe)$", "lymph node"),
    (r"^(?:cerebellum|spinal cord|central nervous system)$", "brain tissue"), (r"^(?:(?:bovine |cattle |calf |lamb |goat )?hides?(?: on plant)?|sheepskin|skin|foreskin|sheep hoof|hoof|foot hoof|scales)$", "skin specimen"),
    (r"^(?:f ?swab|fecal pool swab)$", "fecal swab"), (r"^(?:animal )?excrete$", "feces/stool"), (r"^cecal ?(?:dairy cow|heifer|sow|steer)$", "cecal content"), (r"^(?:defecation|apoblema of swine)$", "feces/stool"),
    (r"\b(?:mid ?|hind ?|mind)guts?\b|\balimentary (?:tract|canal)\b|^gut of\b|^stomachs of honeybees$|^enteric canal$|^gastrointesinal$", "gut sample (material not stated)"),
    (r"^(?:salivary glands?\b.*|accessory (?:nidamental )?glands?\b.*|adrenal gland|endocardium|oviduct\b.*|ovaria|test(?:icles?|is)|rabbit testicles|.*\btrophosomes?\b.*|bacteriomes?\b.*|fat bod(?:y|ies)|nephridia of\b.*|swim bladder|bladder wall|forestomach|joint capsule|organ ?material|vascular graft tissue|li abdominoperineal res)$", "biopsy/tissue"),
    (r"^(?:yolks?|yolk ?sac[k]?(?: pool| infection)?|animal avian yolk sac|egg (?:yolks?|content|surface|follicle)|(?:chicken )?egg ?shells?|chicken egg(?: content| shell)?|chelonia mydas egg|dead fertilized egg|fertilized egg)$", "egg"),
    (r"^(?:body ?fluid|liquid|liquido|other (?:endod)?fluids?|sterile liquid|punctuate liquid|biological liquide|secret[ea]?|secreta|collection drainage|drained material|drain(?:age|ing)|drainvocht\b.*|drainfl\w*(?: \w+)?|(?:postoperative |jp |ir |redon |ptcd |chest tube |abdominal tube |gastrostomy tube |peg tube |tube |other )?(?:\w+ ){0,3}drainage(?: \w+){0,3})$", "body fluid/aspirate (not specified)"),
    (r"^discharge\b|\bdischarge$|^exud\w*$", "wound exudate/discharge"),
    (r"^(?:.*\b(?:cath\w*|katheter|cvc|cvl?|uvc|tube|line|suction|folyes|lijn|intubation|arterial|vascath|cut down) ?tips?|tips?(?: (?:arterial|cvl|culture|vascath|of (?:central|long) line))?|lijntip|cut down tip|(?:central|arterial|art|iv|cv|long)(?: venous)? lines?(?: white)?|patient arterial line|indwelling (?:needle|device|suction)|deep venous indwelling needle|"
     r"(?:implantable |medical )?device|(?:other |av |vascular )?grafts?(?: site)?|(?:breathing|chest|feeding|gastrostomy|nephrostomy|nasointestinal|nasojejunal|jg|peg|rubber|esophageal|canine esophagostomy) tubes?(?: bu)?|urostomy device|intracardiac lead|fracture plate|surgical plates?|surgery plates canis lupus familiaris|underskin canula|inside of tube)$", "medical device/catheter"),
))
_NATURAL_SAMPLES = tuple((_rx(pattern), label) for pattern, label in (
    (r"\b(?:sand|silt)stone\b|^lavastone$|\bserpentinized peridotite\b|^surface of weathered biotite$", "rock/mineral"), (r"^(?:.*\bsandy loam\b.*|loam\b.*|anthill sandy|mountain meadow sandy|dirt\b.*)$", "soil"), (r"^(?:kimmeridge |pit )?clay$|^bentonite clay formations$", "soil"),
    (r"\bsea surface microlayer\b|\bseawate\b|^sea surface$", "seawater"), (r"^(?:.*\bmeltwater\b.*|surface glacier|iceberg)$", "ice/snow"), (r"^(?:spring ?water)$", "spring water"), (r"^(?:stream ?water\b.*)$", "river/stream water"), (r"^(?:standing ?water|backwater|tail ?water)$", "water"),
    (r"^(?:deep )?subsurface fluids?$", "groundwater"), (r"\brhizo ?soil\b", "rhizosphere soil"), (r"\bhot spring biomat\b|\bbenthic mat\b", "microbial mat"), (r"^sandy beach$|^marine sandy sample\b", "sand"), (r"^decaying wood\b|^driftwood$", "wood"),
))
_PLANT_SAMPLES = tuple((_rx(pattern), label) for pattern, label in (
    (r"\brhizop?here\b|\brhizopshere\b|\brhizoshpere\b|\brhizosphrere\b|^root ?zone$|\bendorhizosphere\b|\bectorhizosphere\b", "rhizosphere soil"), (r"^(?:birch wood|decaying oak heartwood)$", "wood"), (r"^tree barks?$", "plant stem"), (r"^(?:young leave|leafs from .*|lemon tree leafs)$", "plant leaf"),
    (r"^(?:oat |orchardgrass |plant |paper mulberry )?silage$|^haylage$|\balfalfa hay$", "animal feed"), (r"^(?:.*\b(?:infected|diseased|symptomatic|affected|rotted) (?:\w+ ){0,2}(?:plant|fruit|tree|sapwood)\b.*|(?:soft rot |necrotic (?:oak )?|bleeding |common scab )?lesions?(?: of .*)?|fruit necrosis|plant surface)$", "plant tissue"),
))
_FARM_SAMPLES = tuple((_rx(pattern), label) for pattern, label in (
    (r"\bsilage$|^haylage$|^maize ensilage$|^whole plant corn silage$|\bfeed crumbles$|^barn feed sample$|^(?:poultry house|animal) feed$", "animal feed"), (r"^cow tank ?milk$", "milk"),
    (r"^(?:milking (?:cup|machine|equipment|apparatus)|milkshake machine|conveyer|egg (?:box|crate)|cook line\b.*|wheel of animal feed cart|dairy equipment filters|food processing surface|milk (?:carafe|fans?|tube))$", "environmental surface/swab"),
))
_BY_GROUP = {"Human": _BODY_SAMPLES, "Animal": _BODY_SAMPLES, "Host type not stated": _BODY_SAMPLES, "Natural environment": _NATURAL_SAMPLES, "Plant": _PLANT_SAMPLES, "Farm and food production": _FARM_SAMPLES, "Healthcare environment": ()}


def sample_of(row: Mapping[str, Any]) -> str:
    if str(row.get("Sample_Type_SD") or ""):
        return ""
    group, source = str(row.get("Source_Category_SD") or ""), re.sub(r"[^a-zà-ÿ/ ]+", " ", _text(row, "Isolation Source"))
    source = re.sub(r"\s+", " ", source).strip()
    if not source or len(source) > 90 or group in _BODY and group != "Animal" and _LIVING.search(source):
        return ""
    return next((label for pattern, label in _BY_GROUP.get(group, ()) if pattern.search(source)), "")


ILLNESSES = tuple((re.compile(pattern), label) for pattern, label in (
    (r"\bscours?\b|\bwatery stools?\b|\bdiahearra\b", "diarrheal disease"), (r"\bbornchopneumonia\b|\bbronchopneum?pnia\b|^(?:multiple )?pna$|\bpleuorpneumonia\b", "pneumonia"),
    (r"^(?:ards|rds)$|\brespiratory (?:arrest|insufficiency)\b|\bpulmonary insufficiency\b|\bcardiorespiratory arrest\b", "respiratory failure"), (r"^(?:age )?aki\b|\bacute kidney injury\b|\brenal (?:impairment|inadequacy)\b|\brenalinsufficiency\b|^uremic$", "kidney disease"),
    (r"\bphlegmons?\b|\badenophlegmon\b|\bcarbuncles?\b|\bwhitlow\b|\bparonychia\b|\bpanaritum\b|\bcellulitus\b|\bfurncles?\b|^bumble ?foot$|\bpyomyositis\b", "skin and soft tissue infection"),
    (r"^(?:cva|ich|sah|iph)$|\bcerebral ?infarct\b|\bcerebral (?:bleeding|vascular accident)\b|\bcerobrovascular accident\b|\bbrain bleed\b|\bthalamic infract\b|\bhematencephalon\b|\btransient isch?emic attack\b|\bcerebro vascular\b", "stroke/cerebrovascular disease"),
    (r"^tbi$|\bcraniotrauma\b", "traumatic brain injury"), (r"\bpressure (?:ulcers?|sores?)\b|\bdecubit\w*\b|\bbed ?sores?\b", "pressure ulcer"), (r"\bfoot ulcer of diabetic patient\b|\bdiabetic (?:ulcer|wound)\b", "diabetic foot"),
    (r"^shingles$|\bherpes zoster\b", "herpes zoster"), (r"\bnephrolithiasis\b|\buroliths?\b|\burolithiasis\b|\burocystolithiasis\b|\b(?:urinary|renal|kidney|bladder) (?:bladder )?(?:calcul[ui]s?|stones?)\b|\bcystoliths?\b|\bstruvites?\b|\buteric stone\b|\bureteric stone\b", "urolithiasis"),
    (r"\bcholecyst(?:isis|it)\b|\bcholecystolithiasis\b|\bcholangiolithiasis\b|\bcholedocholith\b", "gallstone disease"), (r"^(?:cad|ihd|ami|stemi|nstemi|angina|angina pectoris|unstable angina|stable angina|heart attack)\b", "coronary artery disease"), (r"^chf$|\baortic dissect\w*|\bdissection of aorta\b|\batrial fibrillation\b|\bcardiomyopathy\b", "cardiovascular disease"),
    (r"^bph$|\bprostr?atic (?:hypertrophy|hyperplsia)\b", "prostatic hyperplasia"), (r"^(?:cauti|uit|cysitits|diabetic uti)$|\burinary tract inf$|\bpyelomephritis\b|\bpyelonephrtitis\b", "urinary tract infection"),
    (r"^(?:crbsi|bacteriemy|bacterimea|blood ?stream|infeccao sanguinea|blood ?stream ?infection|septic)$|\bpneumosepsis\b", "sepsis/bacteremia"), (r"\bnecroti[sz]ing enterocolit\w*", "enterocolitis"), (r"\bgangrene\b|^black ?leg\b|^black quarter$", "gangrene"),
    (r"\bbrsv\b|\bbovine respiratory (?:virus|diseases complex)\b", "bovine respiratory disease"), (r"\bpink ?eye\b|\bconjunctivis\b", "conjunctivitis"), (r"^otitus$|^chronic om$|\bom with hard ware\b", "otitis"), (r"\bearly childhood (?:dental )?caries\b", "dental caries"), (r"\bperiodontits\b", "periodontal disease"),
    (r"\bapenditis\b|\bappendicolith\b", "appendicitis"), (r"\bnecrotizing fascitits\b", "necrotizing fasciitis"), (r"\bnecrotizing pancreatis\b", "pancreatitis"), (r"\barthrtis\b|\bpolyartrhitis\b|\barthriti\b|\bartritis\b|\barthitis\b", "arthritis"), (r"^septic joint$", "septic arthritis"), (r"\buterine inflammation\b", "endometritis"),
    (r"\brickettsioses\b", "rickettsiosis"), (r"\bleptospiroses\b", "leptospirosis"), (r"\binfectiouscoryza\b", "infectious coryza"), (r"\bhuanglongbing\b", "huanglongbing"), (r"\bstreptococc?osis\b|\bstreptococcusis\b|\bstreptococose\b", "streptococcosis"), (r"\bplacentits\b", "placentitis"), (r"\bdiverticulits\b", "diverticulitis"),
    (r"^(?:relapsed )?aml\b", "leukemia"), (r"^(?:breast ca|sclc|scc|oscc|gist|neopleasia)$|^ca (?:bladder|breast|buccal|head of pancreas)\b|^dlbcl\b|\bhepatic malignancy\b", "neoplasm/cancer"), (r"\bdog bite\b|\bbite wounds?\b|\blacerations?\b|\bdegloving\b|\bgunshot wound\b|\btraffic accident\b|\bhit by car\b|\bpneumothorax\b", "injury"),
    (r"^ibs\b|\birritable bowel\b", "irritable bowel syndrome"), (r"\bcervictis\b", "cervicitis"), (r"\bepididymitis\b", "epididymitis"), (r"\btenosynovitis\b", "tenosynovitis"), (r"\bconcussion\b", "traumatic brain injury"), (r"^sle$", "systemic lupus erythematosus"),
))


# A material word that is part of a name ("snow leopard"), and specimens whose misspelled name was taken for some body fluid.
_FLUID = {"body fluid/aspirate (not specified)"}
WORDS_IN_NAMES = tuple((_rx(pattern), wrong, right) for pattern, wrong, right in (
    (r"\bcherry tomato\w*\b", {"stone fruit"}, "tomato"), (r"^cutaneous nodules?$|^skin nodules?$", {"root nodule"}, "skin specimen"), (r"^rheumatoid nodules?$", {"root nodule"}, "biopsy/tissue"), (r"\broot exudates?\b", {"wound exudate/discharge"}, "rhizosphere soil"),
    (r"\bmud crab\b.*\btank\b", {"sediment"}, "aquaculture/pond water"), (r"^salmon river\b", {"fish"}, "river/stream water"), (r"\bsediments? (?:beside|adjacent to|near) (?:sperm )?whale carcass\w*", {"carcass"}, "marine sediment"),
    (r"^louse from (?:the )?fur of\b", {"hair/wool"}, ""), (r"^thrips from\b", {"plant flower"}, ""), (r"\bbreaded (?:cod|fish|haddock|pollock)\b|^hoki fish\b.*\bbreaded\b", {"cereal/flour/bakery product"}, "fish"),
    (r"\bbreaded (?:raw )?(?:shrimps?|prawns?|coc\w*nut shrimp)\b", {"cereal/flour/bakery product"}, "shrimp/prawn"), (r"\bbreaded crab\b|\bcrab cakes?\b", {"cereal/flour/bakery product"}, "crab/lobster/crayfish"), (r"\bbreaded oysters?\b", {"cereal/flour/bakery product"}, "oyster"), (r"\bbreaded scallops?\b", {"cereal/flour/bakery product"}, "clam/mussel/scallop"),
    (r"\bsnow leopard\b|\bsnowy (?:egret|owl)\b|\bsnowshoe hare\b", {"ice/snow"}, ""), (r"\bsand rat\b", {"sand"}, ""), (r"\bwood tick\b|\binsect from wood\b|^barnacle at wood pile", {"wood"}, ""),
    (r"^little rock\b|\btick\b|^ant nest on rock$|\bbarnacle on rock\b|^(?:urinary|bladder|kidney)\b.*\bstones?\b", {"rock/mineral"}, ""), (r"\bpsyllids?\b", {"potato"}, ""), (r"^(?:lesser canada goose|northern shoveler duck)$", {"duck/goose meat"}, ""),
    (r"^air ?sacs?$", {"air/aerosol"}, "respiratory specimen"), (r"^(?!.*\b(?:sinks?|floors?|hospital|room|plant)\b)(?:(?:abdominal|abs pelvic|cardiac|perit|surgical|other liquid) drain\b.*|.*\bdraining tract\b.*|drain (?:tract|punctaat|liquid|from toe|inserting site)\b.*)", {"environmental surface/swab"}, "body fluid/aspirate (not specified)"),
    (r"\b(?:cerbrospinal|cerebospinal|cerebroespinal|cerebrosipnal|cerebrospianl|cereprospinal|cerobrospinal|cephalorr?achidian) fluid\b", _FLUID, "cerebrospinal fluid"),
    (r"\b(?:endo|oro|naso)?t(?:r)?(?:ach|aqu|acha|achi)\w* (?:aspirates?|secretions?)\b|\bendotrr?a\w+ (?:aspirate|secretion)\b", _FLUID, "tracheal/bronchial aspirate"),
    (r"^(?:(?:right|left|rt|lt|r|l|sonicate) )*(?:knee|hip|elbow|shoulder|ankle|wrist|stifle|joint|jiont)(?: joint)? (?:fluid|aspirate|secretion)s?$|^(?:body )?(?:fluid|aspirate)(?: body)? (?:(?:right|left|r|l|rt|lt) )?(?:knee|hip|elbow|shoulder|ankle|wrist|joint)(?: joint)?$", _FLUID, "synovial/joint fluid"),
))


def fill(row: dict[str, Any], write: Callable[..., None], group_of: Callable[[str], str]) -> None:
    if sample := sample_of(row):
        write("Sample_Type_SD", sample, METHOD, group_of)
    if row.get("Host_Disease_SD") == "scleroderma" and "scleroderma citrinum" in _text(row, "Isolation Source", "Host", "Host Disease"):
        write("Host_Disease_SD", "", "missing")
