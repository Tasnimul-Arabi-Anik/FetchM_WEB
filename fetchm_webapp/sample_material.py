"""What was physically sampled, read from the submitted words.

One vocabulary serves `Sample_Type_SD` and `Environment_Medium_SD`. A rule names a material
("feces/stool", "marine sediment"), never a place ("farm", "sink") or a laboratory form ("pure culture").
The first rule that fits a text wins, so the specific ones come first.
"""

from __future__ import annotations

import re
from functools import lru_cache
from typing import Iterable

HOST, ENVIRONMENT, FOOD, GENERIC, CULTURE = "host", "environment", "food", "generic", "culture"

_SITES = (
    ("nasopharyngeal", r"naso-? ?ph[ar]*yn\w*|naso-?phaynx|nasalpharyn\w*|\bnps?\b(?= swab|$)|nasotrache\w*"),
    ("throat/oropharyngeal", r"\bthroat|oro-? ?pharyn\w*|\bpharyn\w*|tonsil\w*"),
    ("nasal", r"\bnasal|\bnose\b|\bnares?\b|\bnaris\b|\bsinus(?:es)?\b|nostril\w*"),
    ("oral", r"\boral\b|\bmouth\b|\bbuccal|\btongue|gingiv\w*|\bpalat\w+"),
    ("rectal/perianal", r"\brectal\b|\brectum\b|peri-?rect\w*|peri-?an\w+|\bperine\w*|\banal\b|\banus\b|\brecto-?anal\b"),
    ("cloacal", r"\bcloac\w*"),
    ("vaginal", r"vagin\w*|\bintroitus\b"),
    ("urethral", r"\bureth\w*"),
    ("cervical", r"\bendocervi\w*|\bcervi(?:x|co\w*)\b|\bcervical\b(?! (?:spin|lymph|canc|carc|aden))"),
    ("genital/reproductive tract", r"\bgenital\w*|urogenit\w*|genito-?urin\w*|\buter(?:us|ine)\b|intrauterine|endometri\w*|\bvulv\w*|\bpenis\b|\bpenile\b|\bprepu\w+|reproductive tract|\bprostat\w*|\bovar(?:y|ies|ian)\b|\bfallopian"),
    ("ear", r"\bmastoids?\b|\bears?\b(?! (?:of|rot))|\botic\b|\bauricular\b|\bear canal\b|\bmiddle ear\b"),
    ("eye", r"\beyes?\b|conjunctiv\w*|\bocular\b|\bcornea\w*|\bvitreous\b|\bintraocular\b"),
    ("wound/lesion", r"\bincisions?\b|\bwounds?\b|\bulcers?\b|\blesions?\b|\bburns?\b|\bbite\b|\bsurgical site\b|\bfistula\b|\babdom\w+ (?:site|sample)"),
    ("tracheal/bronchial", r"\btrache\w*|\bbronch(?!iect|iti|iol)\w*|\bendotrach\w*"),
    ("skin", r"\bskin\b(?! and (?:soft|toft))|\bgroin\b|\baxill\w*|\bingui?nal\b|\bforearm\b|\bforehead\b|\bcheeks?\b|\bscalp\b|cubital[- ]fossa|\bumbilic\w*|\bnavel\b|\bcutaneous\b|\bepiderm\w*|\bsebum\b|\btoe ?web\b|\bpalms?\b(?! (?:wine|sap|oil|toddy|trees?|groves?|lea(?:f|ves)|kernel|fruit))|\bhands?\b(?! wash)|\bnipple\b|\bteats?\b"),
    ("respiratory", r"\bair ?sacs?\b|\brespirat\w*|\bairways?\b|\bpulmonary (?:sample|specimen)"),
)
_SITES = tuple((name, re.compile(pattern)) for name, pattern in _SITES)
_SWAB = re.compile(r"\bswab\w*|\bswap\b")
_NO_HOST_SWAB = re.compile(
    r"\benviron\w*|\bdrag\b|\bboot|\bsurface|\bfloor|\bdrain|\bsink|\bsponge|\bfood|\bfacility|\bplant\b|\bequipment|\bdoor|\btable\b|\bbed ?rail|\bhouse|\bbarn|\bhatcher|"
    r"\bcage|\btoilet|\bshower|\bfaucet|\btap\b|\bward\b|\bicu\b|\bnon-?zone|\bzone \d|\broom\b|\bmachine|\bconveyor|\btray|\btruck|\bwall|\bequip"
)

# (label, kind, pattern, pattern that must not be there)
_RULES = (
    # body fluids and excretions
    ("cerebrospinal fluid", HOST, r"\bcsf\b|cerebro-? ?spinal|\bspinal fluid|\bliquor cerebro|^liquor$|\blumbar puncture", ""),
    ("pleural fluid", HOST, r"\bpleura\w*(?: \w+)? (?:fluid|effusion|empyema|exudate|drain\w*|aspirate)|\bpleural\b$|\bthora\w+ fluid|\bempyema\b", ""),
    ("peritoneal/ascitic fluid", HOST, r"\bascit\w*|\bsero-?peritone\w*|\bperitoneal\b(?! dialysis catheter)|\babdominal (?:fluid|drain\w*)|\bperitoneum\b", r"\bbiopsy"),
    ("synovial/joint fluid", HOST, r"\bsynovia\w*|\b(?:joint|knee|hip)(?: \w+)? (?:fluid|aspirate|puncture)", r"\btissue|\bbiopsy"),
    ("amniotic fluid", HOST, r"\bamniotic", ""),
    ("pericardial fluid", HOST, r"\bpericardi\w+ (?:fluid|effusion)", ""),
    ("bronchoalveolar lavage fluid", HOST, r"\bbalf?s?\b|\bbronch\w*[- /]*alveol\w*|\bbronch\w*[- ]lavage|\balveolar lavage|\bmini-?bal\b|\blung (?:lavage|wash\w*)", ""),
    ("tracheal/bronchial aspirate", HOST, r"\btrach (?:aspirat\w*|secret\w*)|\b(?:endo-?)?(?:trache\w*|bronch\w*)(?: \w+)?[ _-]+(?:aspirat\w*|secret\w*|wash\w*|brush\w*|suction\w*|fluid|exudate|tube)|\baspirat\w*[ _-](?:trache\w*|bronch\w*)|\b(?:eta|etas)\b$|\bbronchial\b$|\bsputum/bronch|\btracheostomy", r"\bswab|\bbiopsy"),
    ("sputum", HOST, r"\bsputums?\b|\bspututum\b|\bsputm\b|\bexpectorat\w*|\bphlegm\b", ""),
    ("umbilical cord blood", HOST, r"\bcord blood\b", ""),
    ("blood", HOST, r"\bbloo?ds?\b|\bblood ?stream\b|\bbloodstream\b|\bblood ?cultures?\b|\bha?emo ?cult\w*|\bplasma\b(?! membrane)|\bserum\b|\bbuffy coat\b|\bsangre\b|\bbacteraemi\w* isolate", r"\bblood (?:agar|sausage|meal|sucking|product analog)|\bbloodworm|\bcold blood|\blow.?temperature plasma|\bbloodmeal"),
    ("urine", HOST, r"\burines?\b|\burinary (?:sample|specimen|catheter)|\bmid-?stream\b|\burina\b|\burin\b|\bcystocentesis\b|\burinal(?:ysis)?\b(?!s)", r"\burinals? (?:drain|surface|bowl)|\bdrain\b"),
    ("fecal swab", HOST, r"\b(?:f(?:a)?ecal|f(?:a)?eces|stool)(?:/\w+)? swabs?\b", ""),
    ("plant litter", ENVIRONMENT, r"\b(?:leaf|leaves|plant|forest|needle|beech|oak|spruce|pine|wood\w*) ?litter\w*|\blitter layer\b", ""),
    ("poultry litter/bedding", ENVIRONMENT, r"\b(?:poultry|chicken|broiler|turkey|used|deep|farm|house|barn|cage) (?:house )?litters?\b|\blitter\b(?= sample|$| from)|\bbedding\b", r"\b(?:leaf|forest|plant|beech|oak|spruce|pine|needle)\b"),
    ("manure", ENVIRONMENT, r"\bmanures?\b|\bflush(?:ed)? slurr(?:y|ies)\b|\bslurr(?:y|ies)\b(?=.*\b(?:cow|cattle|pig|swine|dairy|farm))|\b(?:pig|swine|cattle|cow|dairy|farm|animal|hog) slurr\w+|\bdunghill\b|\bmuck heap\b", r"\bcompost"),
    ("feces/stool", HOST, r"\b(?:co|po|fo)?f(?:a)?e?ces\b|\bf(?:a)?ecal\w*|\bfecel\b|\bfeaces\b|\bf(?:a)?ecus\b|\bstools?\b|\bdroppings?\b|\bdung\b|\bscats?\b|\bguano\b|\bcoproculture\b|\bcopro\w*|\bmeconium\b|\bdiarrh?o?ea\w*\b(?= sample| stool| specimen|$)|\bfrass\b|\bpoop\b|\bexcrement\w*|\bheces\b|\bstoma ?bag\b", r"\bf(?:a)?ecal contaminat|\bswab|\bdung beetle|\bcat ?fish"),
    ("saliva", HOST, r"\bsalivas?\b|\bsalivary\b(?! gland)|\boral (?:rinse|fluid)|\bmouth ?wash\b|\bspittle\b", ""),
    ("dental calculus", HOST, r"\bcalculus\b|\bdental tartar\b", ""),
    ("dental plaque", HOST, r"\b(?:dental|supra-?gingival|sub-?gingival|sub-? ?mucosal|tooth|bacterial|oral)(?: \w+)? ?(?:plaque|biofilm)s?\b|\bplaque\b|\bperi-?odontal pockets?\b|\bsub-?gingival\b|\bgingival (?:crevice|sulcus|fluid)", r"\bpsoria"),
    ("dental tissue/root canal", HOST, r"\broot canals?\b|\bdental (?:pulp|caries|root)|\bcarious\b|\bdentin\w*|\btooth\b|\bteeth\b|\bdental abscess\b", r"\btooth ?-?(?:brush|paste|pick)"),
    ("bile", HOST, r"\bbile\b|\bbiliary\b|\bgall ?-?bladder\b|\bcholecyst\w*\b", r"\bbile (?:acid|salt)|\bbiopsy"),
    ("gastric tissue/biopsy", HOST, r"\bgastric\b|\bstomach\b|\bantr(?:um|al)\b|\bcorpus biops", r"\bcontent|\bjuice|\baspirate|\bfluid|\blavage|\bacid"),
    ("gastric contents", HOST, r"\b(?:gastric|stomach) (?:content\w*|juice|aspirate|fluid|lavage)", ""),
    ("rumen content", HOST, r"\brumens?\b|\bruminal\b|\breticulo-?rumen\b|\brumen liquor", r"\bbiopsy|\bepitheli\w*|\bpapilla|\bin vitro\b"),
    ("cecal content", HOST, r"\bca?ec(?:um|al|a)\b|\bcaecal\w*|\bca?ecal\b|\bcaecum\w*|\bileo-?caecum\b", r"\btonsil"),
    ("human milk", HOST, r"\b(?:breast|human|mother'?s) milk\b|\bcolostrum\b", ""),
    ("milk", HOST, r"\bmilk\b|\bmastitic?\b|\bquarter milk|\bmilch\b", r"\bpowder|\bdried|\bsoy|\bcoconut|\balmond|\boat|\bchocolate|\bformula|\bmilk ?(?:tea|shake|product|replacer|filter|tank|house|parlou?r|machine)|\bferment|\bmilking"),
    ("semen", HOST, r"\bsemen\b|\bseminal\b|\bsperm\b", r"\bsperm whale"),
    ("menstrual fluid", HOST, r"\bmenstr\w+", ""),
    ("placental/fetal tissue", HOST, r"\bplacent\w*|\bfo?etus\w*|\bfo?etal\b|\bchorio\w*|\bstill-?born\w*|\babort(?:ed|us|ion)\b|\bstomach content of fetus", ""),
    ("bone marrow", HOST, r"\bbone marrow\b", ""),
    ("hemolymph", HOST, r"\bha?emolymph\w*", ""),
    ("pus/abscess material", HOST, r"\bpus\b|\bpurulen\w*|\babs?c?ess\w*\b|\babcess\w*|\bfuruncl\w*|\bboils?\b(?! water)|\bpustul\w*|\bcarbuncle", r"\bswab"),
    ("wound exudate/discharge", HOST, r"\b(?:wound|ulcer|lesion|ear|vaginal|nasal|eye|penile|urethral|drain\w*)[ _-](?:exudate|discharge|secret\w*|drain\w*|fluid)|\bexudates?\b|\bdrain(?:age)? fluid\b|\bfluid drain", r"\bmine\b|\bsink|\bfloor|\bfield|\bagricult|\bsea ?water|\bmesocosm"),
    ("mucus", HOST, r"\bmucus\b|\bmucous\b(?! membrane)", ""),
    # tissues and organs
    ("sponge tissue", HOST, r"^sponge\b(?! swab)|\bsponge (?:tissue|metagenome|sample|body|mesohyl|host|holobiont|homogenate|cells?|associated)|\bmarine sponges?\b|\bdemospong\w*|\bporifera\b|\bmesohyl\b|\breef sponge", r"\bswab|\bdrain|\bcarcass|\benvironmental sponge|\bcellulose"),
    ("coral tissue", HOST, r"\bcorals?\b(?! reef (?:sediment|sea ?water|water|sand)| sand)|\bpolyps?\b(?= of)|\bgorgonian\b", r"\breef (?:sediment|water|sea ?water|sponge)|\breef$|\bsponge|\bsurrounding|\bcoral (?:sand|rubble)"),
    ("lichen thallus", HOST, r"\blichens?\b", ""),
    ("root nodule", HOST, r"\bnodules?\b", r"\bferromangan\w*|\bmangan\w*|\bpolymetallic|\bskin|\blymph|\bdeep.?sea|\blungs?\b|\bthyroid|\bnodule swab"),
    ("rhizosphere soil", ENVIRONMENT, r"\brhizo-?spher\w*|\broot[- ]associated soil|\brhizoplane\b|\brhizosheath\b", ""),
    ("plant root", HOST, r"\broots?\b(?! canal| of (?:the )?tongue)|\brhizomes?\b|\bstolons?\b", r"\btooth|\bdental|\bvegetable"),
    ("plant tuber/bulb", HOST, r"\btubers?\b|\bbulbs?\b(?! light)|\bcorms?\b", r"\blight"),
    ("plant leaf", HOST, r"\blea(?:f|ves)\b|\bphyllo-?spher\w*|\bfoliar\b|\bfoliage\b|\bcladodes?\b|\bfronds?\b|\bneedles\b", r"\bleaf ?litter|\bcutter|\bleaf ?hopper|\bcompost|\bgreens\b|\bsalad"),
    ("plant stem", HOST, r"\bstems?\b|\btwigs?\b|\bbark\b|\bstalks?\b|\bpetioles?\b|\bbranch(?:es)?\b(?= of|$)|\btrunk\b|\bxylem\b|\bshoots?\b|\bcane\b(?= tissue)|\bcankers?\b", r"\bcell|\bbrain ?-?stem|\bhumeral stem"),
    ("plant flower", HOST, r"\bflowers?\b|\bblossoms?\b|\binflorescen\w*|\bpollen\b|\bnectar\b|\bpetals?\b|\banthers?\b", r"\bcauliflower|\bsunflower seed|\bflower of sulfur|\bflower ?clams?\b"),
    ("plant seed", HOST, r"\bseeds?\b(?! sprout)|\bspermosphere\b|\bkernels?\b", r"\bseed ?water|\bseeding|\bsludge|\bseedling|\bseed (?:culture|bank)|\bsesame|\bmustard"),
    ("plant endosphere", HOST, r"\bendo-?spher\w*|\bendophyt\w*", ""),
    ("plant gall/tumor", HOST, r"\b(?:crown|stem|root|leaf|olive) ?galls?\b|\bgalls?\b", ""),
    ("plant tissue", HOST, r"\bplant (?:tissue|material|cell|sample|part|sap)s?\b|\bseedlings?\b|\bgrass(?:es)?\b(?! ?land| ?carp| ?hopper| soil| ?cutter)|\bphloem\b|\bmoss(?:es)?\b(?! landing)|\bsphagnum\b(?! peat)|\bduckweed\b|\btrees? (?:tissue|sample)", r"\bpeat"),
    ("algal/seaweed tissue", HOST, r"\bsea ?weeds?\b|\bmacro-?alga\w*|\bkelps?\b(?! forest| gull| seedling pond)|\bthall(?:us|i)\b|\balgal? (?:tissue|surface|sample|bloom|mat|culture)|\bmicro-?alga\w*|\bphycospher\w*|\bphyto-?plankton\b|\bdiatoms?\b|\bdinoflagellat\w*|\balgae\b|\bpyropia\b", r"\bwater\b|\bpond|\bsediment|\bseawater|\bwastewater"),
    ("fungal/mushroom tissue", HOST, r"\bfruiting bod(?:y|ies)\b|\bmyceli\w*|\bfungus garden|\btruffles?\b|\bfungus\b(?= tissue|$)|\bhyph(?:ae|al)\b", ""),
    ("gill", HOST, r"\bgills?\b", ""), ("feather", HOST, r"\bfeathers?\b", ""), ("hair/wool", HOST, r"\bhairs?\b|\bwool\b|\bfur\b", r"\broot hair|\bhair (?:cutting|dye|product|condition|gel|lotion|shampoo)"),
    ("lung tissue", HOST, r"\blungs?\b|\bpulmonary (?:tissue|biops\w*|abscess)|\bpneumonic lung", r"\btransplant recipient"), ("liver tissue", HOST, r"\blivers?\b|\bhepatic\b|\bhepatopancrea\w*", r"\bchicken livers?$|\bfood"),
    ("spleen tissue", HOST, r"\bspleens?\b|\bsplenic\b", ""), ("kidney tissue", HOST, r"\bkidneys?\b(?! bean)|\brenal\b(?! transplant)", r"\bkidney bean"), ("heart tissue", HOST, r"\bheart\b|\bmyocard\w*|\bcardiac (?:valve|vegetation|tissue)|\b(?:aortic|mitral|heart) valves?\b|\bvalve\b(?= tissue|$)|\b(?:cardiac|valve|valvular|endocardial) vegetations?\b", r"\bvegetation (?:cover|type|zone)|\bheart of palm|\bblood"),
    ("brain tissue", HOST, r"\bbrains?\b(?![- ]?(?:&|and)?[- ]?heart)|\bmening(?:es|eal)\b|\bcerebr\w+ (?:abscess|tissue)", ""), ("lymph node", HOST, r"\blymph(?: ?nodes?|atic\w*)?\b|\bbubos?\b", r"\blymphoma"),
    ("bone tissue", HOST, r"\bbones?\b|\bfemur\b|\bfemus\b|\btibia\w*\b|\bsternum\b|\bvertebra\w*|\bosteo-?articular\b|\bbony\b", r"\bbone meal|\bbone marrow"), ("muscle tissue", HOST, r"\bmuscles?\b", ""),
    ("intestinal tissue", HOST, r"\b(?:intestin\w*|colon\w*|gut|ileum|ileal|colorectal|rectal|bowel|duoden\w*)(?: \w+)? (?:biops\w*|tissue|mucosa\w*|epithel\w*|wall|tumou?r)\b|\b(?:biops\w*|mucosa\w*) (?:of|from) (?:the )?(?:colon|intestin\w*|ileum|gut|rectum)", ""),
    ("gut content", HOST, r"\bguts?\b|\bintestin\w*|\binstestin\w*|\bileum\b|\bileal\b|\bjejun\w*|\bduoden\w*|\bcolon\b|\bcolonic\b|\bdigest(?:a|ive|ives)\b|\bgastro-? ?intestin\w*|\bbowels?\b|\bchyme\b|\bcrop\b(?! (?:soil|field|land|rotation))|\bgizzard\b|\b(?:mid|hind|fore)-?gut\b|\bcrops?\b(?= content)|\bg\.?i\.? tract\b", r"\bgut(?:ter|ted)|\bdigester|\bloading crop"),
    ("biopsy/tissue", GENERIC, r"\bbiops\w*|\btissues?\b|\borgans?\b(?!ic)|\btumou?rs?\b|\bcarcinoma\b|\bmucosa\w*\b|\bviscer\w*|\bnecrops\w*|\bautops\w*|\bfine needle\b|\bdebrid\w*", r"\bsoft tissue infection|\btoft tissue|\btissue (?:culture|paper)|\bskin and soft"),
    ("medical device/catheter", HOST, r"\bcatheters?\b|\bcvc\b|\bcannula\w*|\bimplants?\b|\bprosthe\w*|\bpace-?maker\b|\bstents?\b|\bdrain tip\b|\bline tip\b|\bventilator (?:tube|circuit)|\bintubation tube|\bdialys\w+ (?:line|cath)", r"\bdental implant|\bdialysis water|\binfection"),
    ("carcass", FOOD, r"\bcarcass\w*|\bcarcacess?\b|\bcarcase\w*", ""),
    # wastewater and engineered
    ("hospital wastewater", ENVIRONMENT, r"\b(?:hospitals?|clinic\w*|healthcare|medical)(?: \w+)? (?:sewage|waste ?water|effluent|sewer\w*)", ""),
    ("activated sludge", ENVIRONMENT, r"\bactivated sludges?\b|\bactive sludge\b|\bmixed liquor\b|\baerobic granul\w*|\banammox\b.*\b(?:sludge|granul\w*|biomass)|\b(?:nitrify|denitrify)\w+ sludge", ""),
    ("anaerobic digester sludge", ENVIRONMENT, r"\banaerobic (?:digest\w*|sludge|granul\w*)|\bdigest(?:er|ate|ed sludge)\w*|\bbiogas\b|\bmethanogenic (?:sludge|reactor|bioreactor)", ""),
    ("sludge", ENVIRONMENT, r"\bsludges?\b|\bbiosolids?\b", ""),
    ("sewage", ENVIRONMENT, r"\bsewage\b|\bsewers?\b|\bsewerage\b|\bseptic tank\b", r"\bsewage plant isolate"),
    ("industrial effluent/process water", ENVIRONMENT, r"\b(?:tannery|textile|dye\w*|industrial|factory|distillery|brewery|paper|pulp|pharmaceutical|slaughterhouse|abattoir|dairy|food processing|refinery|coking|mill)(?: \w+)? (?:effluents?|waste ?waters?|process water)|\bcooling (?:tower|water)\w*(?: water)?", ""),
    ("wastewater", ENVIRONMENT, r"\bwaste[- ]?waters?\b|\bwast\w*wat\w*|\beffluents?\b|\binfluents?\b|\bwwtp\b|\bblack ?water\b|\bgr[ae]y ?water\b", ""),
    ("bioreactor content", ENVIRONMENT, r"\bbio-?reactors?\b|\breactors?\b|\bchemostat\b|\bfermenters?\b|\bfermentors?\b|\bbio-?filters?\b", ""),
    ("landfill leachate", ENVIRONMENT, r"\bleachates?\b", ""),
    ("mine drainage", ENVIRONMENT, r"\bmine (?:drainage|water)s?\b|\bamd\b|\bacid(?:ic)? mine\b|\bacidic stream\b|\bacid drainage\b", r"\bsediment|\bsoil|\btailing"),
    ("mine tailings", ENVIRONMENT, r"\btailings?\b|\bmine (?:waste|spoil|dump)\b", r"\bsoil|\bwater\b"),
    ("compost", ENVIRONMENT, r"\bcomposts?\w*\b|\bvermicompost", ""),
    # water-bound structures
    ("hydrothermal vent deposit/chimney", ENVIRONMENT, r"\bchi?mne[yi]s?\b|\bhydrothermal (?:deposit|precipitat\w*|sulfide|vent (?:deposit|sulfide|precipit\w*))|\bblack smoker|\bvent (?:chimney|sulfide|deposit)|\bsulfide deposit", ""),
    ("hydrothermal fluid", ENVIRONMENT, r"\b(?:hydrothermal|vent|basaltic crustal|basement|formation)(?: \w+)? fluids?\b|\bcrustal fluids?\b|\bhydrothermal (?:\w+ )?plume|\bdiffuse (?:flow|fluid)", ""),
    ("microbial mat", ENVIRONMENT, r"\b(?:micro\w*|cyanobacterial|bacterial|algal|photosynthetic|phototrophic|biofilm|orange|green|purple|white) mats?\b|\bmats?\b(?= (?:sample|from|in|of|layer|metagenome)|$)|\bstromatolit\w*|\bthrombolit\w*|\bmicrobialit\w*|\bstreamers?\b", ""),
    # sediments
    ("hot spring sediment", ENVIRONMENT, r"\b(?:hot ?springs?|geothermal|thermal spring|geyser)\b.*\b(?:sediment\w*|mud|sinter|sand|soil)\b|\bsediment\w*\b.*\b(?:hot ?springs?|geothermal)\b", ""),
    ("cold seep/deep-sea sediment", ENVIRONMENT, r"\b(?:cold seep|methane seep|seep|hydrothermal|vent|deep[- ]sea|abyssal|hadal|trench|mbsf|sub-?sea ?floor|gas hydrate|mud volcano|oceanic|guaymas)\b.*\bsediment\w*|\bsediment\w*\b.*\b(?:cold seep|methane seep|hydrothermal|deep[- ]sea|mbsf|sub-?sea ?floor|trench)\b|\bseep sediment", ""),
    ("coastal/tidal sediment", ENVIRONMENT, r"\b(?:mangroves?|estuar\w*|salt ?-?marsh\w*|tidal|inter-?tidal|coastal|beach|mud ?flat|sand ?flat|lagoon|harbou?r|bay|fjord|delta|sea ?grass|wadden)\b.*\b(?:sediment\w*|mud|sands?|soils?)\b|\bsediment\w*\b.*\b(?:mangrove|estuar\w*|salt ?marsh|tidal|coastal|lagoon|bay|fjord|sea ?grass)\w*\b|\bmangrove (?:mud|wetland)|\bmud ?flats?\b|\btidal flats?\b", ""),
    ("marine sediment", ENVIRONMENT, r"\b(?:marine|sea|ocean\w*|benthic|seabed|sea ?floor|baltic|arctic|mediterranean|atlantic|pacific)\b.*\b(?:sediment\w*|mud|sand)\b|\bsediment\w*\b.*\b(?:marine|sea|ocean\w*)\b", r"\blake\b|\briver"),
    ("lake/pond sediment", ENVIRONMENT, r"\b(?:lakes?|reservoirs?|ponds?|lacustrine|playa)\b.*\b(?:sediment\w*|mud)\b|\bsediment\w*\b.*\b(?:lakes?|reservoirs?|ponds?)\b|\bpond bottom\b", ""),
    ("river/stream sediment", ENVIRONMENT, r"\b(?:rivers?|streams?|creeks?|riverine|canals?|brook|ditch|hyporheic|floodplain)\b.*\b(?:sediment\w*|mud)\b|\bsediment\w*\b.*\b(?:rivers?|streams?|creeks?|canals?)\b|\bstreambed\b|\briverbed\b", ""),
    ("groundwater/aquifer sediment", ENVIRONMENT, r"\b(?:aquifer|ground ?water|subsurface|borehole)\b.*\bsediment\w*|\bsediment\w*\b.*\b(?:aquifer|ground ?water|subsurface)\b", ""),
    ("sediment", ENVIRONMENT, r"\bsediment\w*\b|\bsed\b(?= sample|$)|\bsilt\b|\bmuds?\b|\bmarine snow\b$|\bsapropel\b", r"\bcore from ice"),
    # ice, soil, rock, air
    ("ice/snow", ENVIRONMENT, r"\bice\b(?! cream|berg lettuce)|\bsnow\w*\b(?! ?pea| crab)|\bglaci(?:er|al)(?: \w+)? (?:ice|surface)|\bfirn\b|\bcryo-?conite\b", r"\bsoil|\bsediment|\bwater\b|\bmarine snow|\bmelt"),
    ("permafrost soil", ENVIRONMENT, r"\bperma-?frost\b|\bactive layer\b|\byedoma\b", ""),
    ("peat", ENVIRONMENT, r"\bpeats?\b|\bpeat ?land\w*|\bbogs?\b|\bfens?\b|\bmires?\b", r"\bfen (?:river|he)\b"),
    ("desert soil/sand", ENVIRONMENT, r"\bdesert\b.*\b(?:soils?|sands?|crusts?)\b|\b(?:soils?|sands?)\b.*\bdesert\b|\bdunes?\b.*\b(?:soils?|sands?)\b|\bbio(?:logical )?(?:soil )?crusts?\b", ""),
    ("agricultural soil", ENVIRONMENT, r"\b(?:agri\w*|farm\w*|crop\w*|paddy|rice|maize|wheat|field|orchard|garden|greenhouse|vineyard|vegetable|arable|cultivated|cotton|soybean|tea|corn|sugar ?cane|pasture|plantation)\b.*\bsoils?\b|\bpaddy\b(?!.*water)|\bsoils?\b.*\b(?:agricultur\w*|farm\w*|paddy|crop\w*|orchard|garden|greenhouse|vineyard)\b", ""),
    ("forest soil", ENVIRONMENT, r"\b(?:forest|wood ?land|rain ?forest|jungle|bamboo|spruce|beech|pine|oak)\b.*\bsoils?\b|\bsoils?\b.*\b(?:forest|wood ?land|rain ?forest)\b|\bforest floor\b", ""),
    ("soil", ENVIRONMENT, r"\bsoils?\b|\bearth\b(?= sample|$)|\bland ?fill (?:bio)?cover|\bregolith\b|\bgrass ?land\b$|\btopsoil\b|\bhumus\b", r"\bsoiled"),
    ("subsurface rock/core", ENVIRONMENT, r"\b(?:subsurface|deep|drill\w*)(?: \w+)? (?:rock|core|shale)s?\b|\bshales?\b|\bcoal\b(?!.*water)|\bcoal ?bed\b|\bcore rock\b|\bores?\b(?! deposit)|\bbasalt\w*\b(?! crustal| fluid)", r"\bfluid|\bwater|\bground ?water"),
    ("rock/mineral", ENVIRONMENT, r"\brocks?\b(?! ?fish| bass| dove| art)|\bstones?\b(?! fruit)|\bgranit\w*|\blime ?stones?\b|\bmarble\b|\bspeleothem\w*|\bstalactit\w*|\bstalagmit\w*|\bminerals?\b(?! water)|\btravertin\w*|\bgypsum\b|\bhalite\b|\bsinter\b|\bmanganese nodules?|\bferromangan\w*|\bpolymetallic|\bpetroglyph|\bmonuments?\b|\bcave wall|\bmoonmilk\b", ""),
    ("sand", ENVIRONMENT, r"\bsands?\b(?!wich)|\bgravels?\b", r"\bsand ?(?:fly|flies|eel|perch|filter|dollar|goby)|\bbeef"),
    ("dust", ENVIRONMENT, r"\bdusts?\b|\bvacuum\b|\bsweepings?\b|\bfluff\b|\blint\b", r"\bmarshmallow|\bcocoa"),
    ("air/aerosol", ENVIRONMENT, r"\bair\b(?! ?(?:sac|way|port|craft|condition\w* (?:unit|surface)))|\bbio-?aerosols?\b|\baerosols?\b|\batmospher\w*|\bcloud water\b", r"\bair sac|\bpackag"),
    ("crude oil/hydrocarbon", ENVIRONMENT, r"\bcrude oils?\b|\bpetroleum\b(?! ether)|\boil (?:reservoir|field|well|spill|sand|slick)\w*|\bdiesel\b|\bfuel\b(?! ethanol)|\basphalt\b|\btar\b|\bhydrocarbon\b(?! degrad)", r"\bsoil|\bsediment|\bwater|\bbrine"),
    ("produced water/fracturing fluid", ENVIRONMENT, r"\bproduced (?:water|fluid)s?\b|\bfrac\w* (?:fluid|water)s?\b|\bflow-?back\b|\bhydraulic\w* fractur\w*|\bfracking\b|\bproduction water\b|\binjection water\b|\boil ?-?field (?:water|brine)", ""),
    ("plastic/microplastic", ENVIRONMENT, r"\b(?:micro-?)?plastics?\b|\bpolyethylene\b|\bpolystyrene\b|\bpolypropylene\b|\bplastisphere\b|\bpvc\b", r"\bplastic (?:surface|curtain|crate)|\benrichment"),
    # waters
    ("estuarine/brackish water", ENVIRONMENT, r"\bestuar\w*(?: \w+){0,3} (?:water|surface layer)|\bbrackish\b|\bestuary water\b|\bwater\b.*\bestuar\w*|\blagoon water\b", ""),
    ("brine/hypersaline water", ENVIRONMENT, r"\bbrines?\b|\bhyper-?saline\b|\bsalterns?\b|\bsalt (?:lakes?|ponds?|pans?|works)\b|\bsoda lakes?\b|\bhalophilic\b|\bcrystalli[sz]er", r"\bpickl|\bkimchi|\bcheese|\bbrine shrimp|\bmat"),
    ("seawater", ENVIRONMENT, r"\bsea ?-?waters?\b|\bsee ?water\b|\bmarine (?:surface )?waters?\b|\bocean\w*(?: \w+){0,2} waters?\b|\bsalt ?water\b|\bcoastal (?:surface )?(?:marine )?waters?\b|\bmarine (?:pelagic|photic|epipelagic|mesopelagic|bathypelagic|water column|layer)|\b(?:epi|meso|bathy)pelagic\b|\bpelagic\b|\bphotic zone\b|\bwater\b.*\b(?:ocean|sea)\b|\b(?:ocean|sea|harbou?r|bay|gulf)\b.*\bwater\b|\bchlorophyll maximum\b|\bseawater\b", r"\blake\b|\briver"),
    ("groundwater", ENVIRONMENT, r"\bground ?-?waters?\b|\baquifers?\b|\bwell ?-?waters?\b|\bbore ?-?holes?\b(?!.*\brock)|\bwells?\b(?= (?:fp|water)|$)|\bsubsurface water\b|\bphreatic\b|\bkarst (?:water|spring)", r"\boil well"),
    ("hot spring water", ENVIRONMENT, r"\b(?:hot ?-?springs?|thermal springs?|geothermal|geysers?|terrestrial spring)\b.*\b(?:waters?|pools?|fluids?|outflow|effluent|plankton\w*)\b|\bwaters?\b.*\b(?:hot ?-?springs?|geothermal|geyser)\b|\bthermal waters?\b|\bhot pool\b", ""),
    ("spring water", ENVIRONMENT, r"\bsprings?(?: \w+)? waters?\b|\bmineral water\b|\bcold springs?\b|\bsulfur springs?\b", r"\bbottled"),
    ("drinking/tap water", ENVIRONMENT, r"\b(?:drinking|driking|tap|potable|bottled|chlorinated|unchlorinated|distribution|supply|municipal|household|building|plumbing|shower|faucet|dental unit|dialysis|hot tub|premise)(?: \w+){0,2} waters?\b|\bwater (?:supply|distribution|dispenser|tank|cooler|main|meter|pipe|heater|fountain|filter|bottle)s?\b|\bshower ?heads?\b|\bdental unit water ?lines?\b|\bwater ?lines?\b|\bice machine\b|\bgranular activated carbon\b|\bsand filters?\b", ""),
    ("rain/storm water", ENVIRONMENT, r"\brain ?-?waters?\b|\bstorm ?-?waters?\b|\brun-?off\b", ""),
    ("irrigation/agricultural water", ENVIRONMENT, r"\birrigat\w+(?: \w+)?(?: water| canal| ditch| pond)|\bagricultural water|\bpaddy(?: \w+)? water|\bdrainage (?:water|ditch|canal)|\bfarm water|\btrough\b|\b(?:cattle|animal|poultry|chicken|livestock) (?:drinking )?water\b", r"\bdrinking water plant"),
    ("aquaculture/pond water", ENVIRONMENT, r"\baqua-?culture(?: \w+)? (?:water|pond|tank)|\b(?:shrimp|fish|prawn|oyster|carp|eel)(?: \w+)? (?:ponds?|farm water|tank|pond water)|\baquari\w+|\bponds?\b.*\bwaters?\b|\bwaters?\b.*\bponds?\b|\bhatchery water\b|\btank water\b|\brecirculating", r"\bpond ?weed|\bballast\b|^water[ -]+tank|\b(?:storage|knockout|collector) tank"),
    ("river/stream water", ENVIRONMENT, r"\b(?:rivers?|streams?|creeks?|brooks?|canals?|riverine|bayou)\b(?: \w+){0,3} (?:water|surface water)\w*|\bwaters?\b(?: \w+){0,5} (?:rivers?|streams?|creeks?|canals?)\b", r"\blake"),
    ("lake/reservoir water", ENVIRONMENT, r"\b(?:lakes?|reservoirs?|dams?|epilimnion|hypolimnion|metalimnion)\b(?: \w+){0,3} water\w*|\bwaters?\b(?: \w+){0,6} (?:lakes?|reservoirs?|dams?)\b|\b(?:epi|hypo|meta)limni\w+|\blake ?water\b", r"\bdam(?:s|'s)? (?:milk|cow)"),
    ("surface water", ENVIRONMENT, r"\bsurface[- ]waters?\b|\bwater surface\b|\bopen water\b", ""),
    ("fresh water", ENVIRONMENT, r"\bfresh ?-?waters?\b", r"\bfish|\bprawn|\bmussel|\bcrab|\bsnail|\bturtle|\bsponge|\bsediment"),
    ("saline water", ENVIRONMENT, r"\bsaline(?: \w+)? water\b", ""),
    ("biofilm", ENVIRONMENT, r"\bbio-?films?\b|\bperiphyton\b|\bepilithon\b|\bslime\b", r"\bdental|\bplaque"),
    ("water", ENVIRONMENT, r"\bwaters?\b(?! ?(?:melon|cress|buffalo|deer|treatment|kefir|bird|fowl|bath|exposure|ingestion|snake|dragon|monitor|flea|strider|lil|spinach|chestnut|system surface))|\baquatic\b(?= (?:sample|metagenome|environment)|$)", r"\bwatery|\bminced|\bmouth"),
    ("culture medium", CULTURE, r"\bbroths?\b|\bagars?\b|\b(?:culture|growth|isolation|microbial|enrichment|bacteri\w+|lb|combo) medi(?:um|a)\b|\bheart[- ]infusion|\bbhi\b|\blb\b|\b7h9\b|\btsb\b|\btsa\b|\bmrs\b|\brogosa\b|\benterococcosel\b", ""),
    # surfaces
    ("environmental surface/swab", ENVIRONMENT, r"\benviron\w*[-:,_ ]+(?:\w+ )?(?:swabs?|sponge|surface|swab sponge)|\b(?:drag|boot|bootie|sock|bootsock|floor|drain|sink|surface|zone \d|equipment|bed ?rails?|door|table|keyboard)\w*(?: \w+){0,2} (?:swabs?|sponge)|\bswabs?(?: \w+){0,3} (?:drain|sink|floor|surface|wall|table|door|environment|equipment)\w*|\bboot ?-?socks?\b|\bbooties?\b|\bshoe ?covers?\b|\bdrains?\b(?!age)|\bsinks?\b|\bfloors?\b|\bp-?traps?\b|\bfood[- ]contact surface|\bdoor ?(?:knob|handle)s?\b|\bbed ?rails?\b|\bcountertops?\b|\bkeyboards?\b|\bmobile phones?\b|\bcell phones?\b|\bventilators?\b(?!.*\bassociated)|\bconveyor|\btoilets?\b|\bfaucets?\b|\btable ?tops?\b|\bbedside|\b(?:hospital|icu|room|household|kitchen|metal|steel|environment\w*|inanimate|plastic) surfaces?\b|\bsurface swabs?\b|\bshower (?:hose|drain)", r"\bocean|\bsea ?floor|\bforest|\bcarcass|\bcave floor|\bvagin"),
)
_RULES = tuple((label, kind, re.compile(good), re.compile(bad) if bad else None) for label, kind, good, bad in _RULES)
_CODE = re.compile(r"[\[(]?\b(?:ENVO|FOODON|UBERON|PO|NCBITaxon|OBI|GENEPIO|NCIT|CHEBI|BTO|BCIO)[:_ ]*(?:ENVO:)?C?\d+\s*[\])]?", re.I)
MATERIAL_KIND = {label: kind for label, kind, _, _ in _RULES} | {f"{organ} sample (material not stated)": HOST for organ in ("gut", "cecal", "rumen")}


def words(value: object) -> str:
    # The NCI Thesaurus number of feces is the one code that is often written without its name.
    text = _CODE.sub(" ", re.sub(r"(?i)^NCIT:C13234$", "feces", str(value or "").strip()))
    return re.sub(r"\s+", " ", text.replace("_", " ")).strip(" ;,|.\"'").lower()


@lru_cache(maxsize=200_000)
def material(text: str, host_sample: bool = False, with_media: bool = False) -> tuple[str, str]:
    """The material one cleaned text names and its kind; body sites count only for samples from a human or animal."""
    if not text or len(text) < 2:
        return "", ""
    swab = bool(_SWAB.search(text))
    if swab and re.search(r"\bcarcass", text):
        return "carcass swab/rinse", FOOD
    if swab and not _NO_HOST_SWAB.search(text):
        for site, pattern in _SITES:
            if pattern.search(text):
                return f"{site} swab", HOST
    for label, kind, good, bad in _RULES:
        if kind == CULTURE and not with_media:
            continue
        if good.search(text) and not (bad and bad.search(text)):
            if label == "biopsy/tissue" and swab:
                continue
            return label, kind
    if host_sample:
        for site, pattern in _SITES:
            if pattern.search(text):
                return f"{site} specimen", HOST
    if swab:
        return ("environmental surface/swab", ENVIRONMENT) if _NO_HOST_SWAB.search(text) else ("swab (site not stated)", GENERIC)
    if host_sample and re.search(r"\b(?:sterile|deep) (?:site|body site|body fluid)|\bnormally sterile\b", text):
        return "sterile site specimen", GENERIC
    if re.search(r"\b(?:body|bodily|biological) fluids?\b|^fluids?$|\bpuncture\b|\baspirates?\b|\bsecretions?\b", text):
        return "body fluid/aspirate (not specified)", GENERIC
    return "", ""


_DIGESTIVE = {"feces/stool", "fecal swab", "cecal content", "rumen content", "gastric contents", "gastric tissue/biopsy", "intestinal tissue", "rectal/perianal swab"}


def first_material(texts: Iterable[tuple[str, str]], host_sample: bool) -> tuple[str, str, str]:
    """(label, kind, column) of the first specific material, or of the first general one."""
    general = ("", "", "")
    gut = ("", "", "")
    for column, text in texts:
        label, kind = material(text, host_sample)
        if label == "gut content" or (gut[0] and label not in _DIGESTIVE):
            # "Human gut metagenome" with the medium "feces" was feces.
            gut = gut if gut[0] else (label, kind, column)
        elif label and kind != GENERIC:
            return label, kind, column
        elif label and not general[0]:
            general = (label, kind, column)
    return gut if gut[0] else general


ALL_MATERIALS = sorted(
    {label for label, *_ in _RULES}
    | {f"{site} {form}" for site, _ in _SITES for form in ("swab", "specimen")}
    | {"gut sample (material not stated)", "cecal sample (material not stated)", "rumen sample (material not stated)"}
    | {"swab (site not stated)", "swab (several body sites)", "sterile site specimen", "body fluid/aspirate (not specified)", "carcass swab/rinse"}
)
