"""Named diseases that the dictionary misses, and labels that contradict a "non-" or "no".

Follows docs/METADATA_SEMANTIC_FIELD_CONTRACT.md: Host_Disease_SD holds a named
disease or a defensible disease class only. Healthy, carrier, colonized, patient,
an organism name alone, a symptom alone or a food stays blank.

Only blank and generic labels are changed. A value naming two different diseases
stays as it was, because one label would hide the other.
"""

from __future__ import annotations

import re
from functools import lru_cache
from typing import Any, Mapping

from second_test_corrections import NEW_ILLNESSES
from source_review import _set

# "Invasive disease" says how ill the person was; the genome says of what.
_INVASIVE = re.compile(r"^(?:adult |acute |other )?invasive(?: \w+){0,2} (?:diseases?|infections?)\b(?!.*\bnon\b)|^invasive(?: \((?:unspecified|other|/)+\))?$|^inv$")
_STREPTOCOCCAL = re.compile(r"^streptococcal? (?:infections?|diseases?)$|^symptomatic infections?$|^streptococcus \w+ (?:infections?|diseases?)$")
_OF_SPECIES = {
    # species: invasive disease, any infection named after the genus
    "Streptococcus pyogenes": ("invasive group A streptococcal disease", "group A streptococcal infection"),
    "Streptococcus agalactiae": ("group B streptococcal infection", "group B streptococcal infection"),
    "Streptococcus pneumoniae": ("invasive pneumococcal disease", "pneumococcal infection"),
    "Neisseria meningitidis": ("meningococcal disease", ""),
    "Escherichia coli": ("invasive Escherichia coli disease", ""),
}
# Words typed with one letter wrong, missing or doubled. A real word one letter away is not in the list.
_KEYWORDS = (
    "infection", "infections", "bloodstream", "bacteremia", "bacteraemia", "septicemia", "septicaemia", "pneumonia", "pneumococcal", "gastroenteritis", "meningitis", "diarrhea", "diarrhoea",
    "urethritis", "endocarditis", "osteomyelitis", "peritonitis", "tuberculosis", "salmonellosis", "typhoid", "urinary", "respiratory", "disease", "mastitis", "bronchitis", "conjunctivitis",
)
_WORDS = frozenset(_KEYWORDS) | {"infected", "infecting", "diseased", "diseases", "respiration", "pneumoniae", "ureteritis", "infectious", "infective"}


def _one_letter_off(word: str, wanted: str) -> bool:
    if abs(len(word) - len(wanted)) > 1 or word[0] != wanted[0]:
        return False
    if len(word) == len(wanted):
        wrong = [i for i, (a, b) in enumerate(zip(word, wanted)) if a != b]
        return len(wrong) == 1 or (len(wrong) == 2 and wrong[1] == wrong[0] + 1 and word[wrong[0]] == wanted[wrong[1]] and word[wrong[1]] == wanted[wrong[0]])
    longer, shorter = (word, wanted) if len(word) > len(wanted) else (wanted, word)
    return any(longer[:i] + longer[i + 1:] == shorter for i in range(len(longer)))


@lru_cache(maxsize=50_000)
def correct_spelling(text: str) -> str:
    def fix(match: re.Match[str]) -> str:
        word = match[0]
        if word in _WORDS:
            return word
        return next((wanted for wanted in _KEYWORDS if _one_letter_off(word, wanted)), word)

    return re.sub(r"[a-z]{7,}", fix, text)


_LONG_TERM = {"diabetes mellitus", "stroke/cerebrovascular disease", "leukemia", "neoplasm/cancer", "coronary artery disease", "chronic obstructive pulmonary disease", "hypertension",
              "cardiovascular disease", "kidney disease", "chronic kidney disease", "hematologic disease", "lymphoma", "myelodysplastic syndrome"}
_WEAK = {"respiratory infection", "salmonellosis"}
GENERIC = {"infectious disease", "respiratory disease", "neoplasm/cancer"}
_MISSING = {"", "absent", "missing", "unknown", "not applicable", "not collected", "not provided", "not available", "na", "n/a", "none", "other", "null", "-"}

# Not a disease statement about this host, or too unsure to name one.
_NOT_STATED = re.compile(
    r"\b(?:health|healthy|healt\w*|carriers?|carriage|coloni[sz]\w*|colonies|colony|like|suspicion|asympt\w*|screen\w*|surveillance|controls?|commensal|(?<!gram )negative|disease free|uninfected|"
    r"no (?:known|history|disease|evidence|symptoms?|information)|not (?:present|detected|known|collected|applicable|informed)|history|contacts?|suspect\w*|possible|rule[sd]? out|"
    r"vaccin\w*|monitoring|incidental|land animals?|meat|dairy|beverages?|supplement|environmental|mock|exposed|recovered|previous|prior|post|after|risk)\b"
)
# "Non-CF" and "no-sepsis" name the disease the host does not have.
_NEGATED = re.compile(
    # A growth medium named after the disease is not the disease either.
    r"\bsynthetic (?:cf|cystic fibrosis)\b|\b(?:non|no|not|without)\s+(?:a\s+|an\s+|any\s+)?(?:cf\b|cystic fibrosis|sepsis|septic\w*|bacter(?:a)?emia|tubercul\w*(?:\s+mycobacteri\w*)?|tb\b|diarrh\w*|pneumonia|mastitis|cancer\w*|neoplas\w*|malignan\w*|tumou?rs?|infect\w*|ipd\b|cardia)"
)
_NTM = re.compile(r"\bnon\s?tubercul\w*|\bntm\b|\bmac (?:lung|pulmonary|disease|infection)|\bmycobacterium avium complex\b|\bm(?:\.|ycobacterium)? ?abscessus (?:lung|pulmonary|infection|disease)")
_INFECTION = r"(?:infections?|infected|infecti?on|disease|abscess(?:es)?)"

# Ordered: a longer or more specific name is taken out of the text before a shorter one is tried.
_RULES = tuple((re.compile(pattern), label) for pattern, label in (
    # Named infections
    (r"(?<!non )\binvasive pneumococcal\b(?: disease| infections?)?|(?<!non )\bipd\b", "invasive pneumococcal disease"),
    (r"\bpn(?:eu|e)moc+oc+al (?:disease|infections?|pneumonia)\b", "pneumococcal infection"),
    (r"\binvasive (?:group a strep\w*|gas)\b(?: disease| infections?)?|\bigas\b", "invasive group A streptococcal disease"),
    (r"\bgroup a strep\w* (?:disease|infections?)\b", "group A streptococcal infection"),
    (r"\bgroup b strep\w* (?:disease|infections?)\b|\bgbs infections?\b", "group B streptococcal infection"),
    (r"\brickettsiosis\b", "rickettsiosis"),
    (r"\bintra ?uterine infection\b|\bendometrial inflammation\b", "endometritis"),
    (r"\blung abscess(?:es)?\b|\bpulmonary abscess(?:es)?\b", "lung abscess"),
    (r"\bmyelodysplas\w+(?: syndromes?)?\b|^mds$", "myelodysplastic syndrome"),
    (r"^(?:h(?:a)?ematologic(?:al)?) (?:diseases?|disorders?)$", "hematologic disease"),
    (r"^aml$", "leukemia"), (r"^t[12]dm$", "diabetes mellitus"), (r"^(?:dental )?caries$", "dental caries"), (r"^rti$|\blung infections?\b", "respiratory infection"),
    (r"\bints\b|\bsalmonella(?: enterica)? infections?\b|\binvasive salmonella\b(?: infections?| disease)?", "salmonellosis"),
    (r"\babdominal abscess(?:es)?\b", "abscess"),
    (r"\bscarlet fever\b", "scarlet fever"),
    (r"\b(?:invasive )?meningococc(?:al|emia|aemia)\b(?: disease| infections?)?|\bneisseria meningitidis infections?\b", "meningococcal disease"),
    (r"\bgono(?:r|rr)h(?:o)?ea\b|\bgonococcal (?:disease|infections?)\b", "gonorrhea"),
    (r"\bsexually transmitted (?:diseases?|infections?)\b|\bst[id]s?\b", "sexually transmitted infection"),
    (r"\blymphogranuloma venereum\b", "lymphogranuloma venereum"),
    (r"\btrachoma\b", "trachoma"),
    (r"\bchlamydiosis\b", "chlamydiosis"),
    (r"\bpsittacosis\b|\bornithosis\b", "psittacosis"),
    (r"\bfowl typhoid\b", "fowl typhoid"),
    (r"\bpullorum(?: disease)?\b", "pullorum disease"),
    (r"\bparatyphoid in pigeons\b|\bsalmonella paratyphoid\b", "salmonellosis"),
    (r"\bparatyphoid(?: fever)?\b", "paratyphoid fever"),
    (r"\btyphoid(?: fever)?\b|\benteric fever\b", "typhoid fever"),
    (r"\b(?:fowl|avian|duck|chicken|poultry) cholera\b", "fowl cholera"),
    (r"\bcholera\b", "cholera"),
    (r"\bshigellosis?\b|\bbacillary dysentery\b|\bdysentery,? bacillary\b", "shigellosis"),
    (r"\binvasive e(?:scherichia|\.)? ?coli (?:disease|infections?)\b", "invasive Escherichia coli disease"),
    (r"(?<!non )\b(?:streptococcal toxic shock(?: syndrome)?|stss)\b", "streptococcal toxic shock syndrome"),
    (r"(?<!non )\b(?:toxic shock syndrome|tss)\b", "toxic shock syndrome"),
    (r"\bstrangles\b", "strangles"),
    (r"\bedema disease\b", "edema disease"),
    (r"\bswine dysentery\b", "swine dysentery"),
    (r"\bh(?:a)?emolytic ur(?:a)?emic syndrome\b|^hus$", "hemolytic uremic syndrome"),
    (r"\bfood ?(?:borne )?(?:poisoning|illness|dis?ease|diseases|infection)\b", "foodborne illness"),
    (r"\bbotulism\b", "botulism"),
    (r"\btetanus\b", "tetanus"),
    (r"\banthrax\b", "anthrax"),
    (r"^(?:(?:bubonic|pneumonic|septicemic|human) )?plague$", "plague"),
    (r"\bvibriosis\b", "vibriosis"),
    (r"\baeromon(?:iasis|osis)\b", "aeromoniasis"),
    (r"\b(?:pneumonic |human )?pasteurellosis\b", "pasteurellosis"),
    (r"\bbartonellosis\b|\bcat scratch disease\b", "bartonellosis"),
    (r"\bglanders\b", "glanders"),
    (r"\bnocardiosis\b", "nocardiosis"),
    (r"\bactinomycetoma\b", "actinomycetoma"),
    (r"\bactinomycosis\b", "actinomycosis"),
    (r"\bactinobacillosis\b", "actinobacillosis"),
    (r"\bscrub typhus\b", "scrub typhus"),
    (r"\bq fever\b", "Q fever"),
    (r"\brelapsing fever\b", "relapsing fever"),
    (r"\brhodococcosis\b", "rhodococcosis"),
    (r"\bedwardsiellosis\b", "edwardsiellosis"),
    (r"\bleprosy\b", "leprosy"),
    (r"\byaws\b", "yaws"),
    (r"\bbrucell?i?osis\b|\bbrucella disease\b", "brucellosis"),
    (r"\blepto(?:s)?pirosis\b", "leptospirosis"),
    (r"\btular(?:a)?emia\b", "tularemia"),
    (r"\blyme (?:disease|borreliosis)\b|\berythema migrans\b", "Lyme disease"),
    (r"\blegionn?aire'?s'?(?: disease)?\b|\blegionellosis\b", "legionellosis"),
    (r"\bwhooping cough\b|\bpertussis\b", "pertussis"),
    (r"\bdiphtheria\b", "diphtheria"),
    (r"\bsyphilis\b", "syphilis"),
    (r"\bmelioidosis\b", "melioidosis"),
    (r"\b(?:neonatal |human |invasive )?listeriose?i?s?\b", "listeriosis"),
    (r"\bsalmonellosis\b", "salmonellosis"),
    (r"\b(?:covid ?(?:19|2019)|sars cov 2 infection)\b", "COVID-19"),
    (r"(?<!haemophilus )(?<!hemophilus )\binfluenza\b(?! e)|^(?:influenza a? ?)?h[1579]n[1-9]$", "influenza"),
    (r"^(?:aids|hiv(?: infection)?|hiv/aids|hiv aids|hiv (?:disease|infected|positive)|human immunodeficiency virus infection)$", "HIV infection"),
    (r"\bclostridioides (?:difficile )?infections?\b|\bcdi\b|\bcdad\b|\bc\.? ?diff\w* infections?\b|\bpseudomembranous colitis\b", "Clostridioides difficile infection"),
    # Tuberculosis after the non-tuberculous forms, which are handled first
    (r"\bpara ?tuberculosis\b|\bjohne'?s(?: disease)?\b", "paratuberculosis"),
    (r"\b(?:pulmonary |bovine |latent |mdr |tb )?tubercul(?:osis|ous)(?: infection| lymphadenitis| meningitis)?\b|\b(?:pulmonary )?tb\b(?: lymphadenitis)?", "tuberculosis"),
    (r"\bmycobacteriosis\b", "mycobacteriosis"),
    # Animals
    (r"\bwatery mouth\b", "watery mouth disease"),
    (r"\benterotox(?:a)?emia\b", "enterotoxemia"),
    (r"\bornithobacteriosis\b", "ornithobacteriosis"),
    (r"\binfectious coryza\b", "infectious coryza"),
    (r"\b(?:infectious |poly ?)?serositis\b|\bpolyserositis\b", "serositis"),
    (r"\bcaseous lymphadenitis\b", "caseous lymphadenitis"),
    (r"\b(?:avian )?colibacill?osis\b|\bescherichiosis\b", "colibacillosis"),
    (r"\bgl(?:a|ä)sser'?s? disease\b", "Glasser disease"),
    (r"\bcontagious equine metritis\b", "contagious equine metritis"),
    (r"\bbovine respiratory disease(?: complex)?\b|^brd$", "bovine respiratory disease"),
    (r"\bhemorrhagic bowel syndrome\b", "hemorrhagic bowel syndrome"),
    (r"\b(?:bacterial )?cold ?water disease\b", "bacterial cold water disease"),
    (r"\bstreptococcosis\b", "streptococcosis"),
    (r"\blac\w*coc\w*sis\b", "lactococcosis"),
    (r"\btenacibaculosis\b", "tenacibaculosis"),
    (r"\bweissellosis\b", "weissellosis"),
    (r"\bfrancisellosis\b", "francisellosis"),
    (r"\bcolumnaris(?: disease)?\b", "columnaris disease"),
    (r"\bfurunculosis\b", "furunculosis"),
    (r"^ahpnd$|\bacute hepatopancreatic necrosis\b(?: disease)?", "acute hepatopancreatic necrosis disease"),
    # Plants
    (r"\bbacterial (?:leaf |cassava |and |panicle )*blight\b", "bacterial blight"),
    (r"\bbacterial wilt\b", "bacterial wilt"),
    (r"\bbacterial (?:black |leaf )?spots?\b", "bacterial spot"),
    (r"\bbacterial leaf streak\b", "bacterial leaf streak"),
    (r"\bbacterial fruit blotch\b", "bacterial fruit blotch"),
    (r"\bbacterial pustule\b", "bacterial pustule"),
    (r"\b(?:citrus|bacterial) canker\b|^canker type [a-z*]+$", "bacterial canker"),
    (r"^black rot(?: disease)?$", "black rot"),
    (r"\bsoft rot\b", "soft rot"),
    (r"\bcrown gall\b(?: disease)?", "crown gall"),
    (r"\bfire blight\b", "fire blight"),
    # Bloodstream, deep and organ infections
    (r"\bsepsis\b|\bsepticemia\b|\bsepticaemia\b|\bseptic shock\b|\bbacteri?[ae]*mi?a\b|\b(?:blood ?stream|blood) infections?\b|^bsi$|\burosepsis\b", "sepsis/bacteremia"),
    (r"\bendocarditis\b", "endocarditis"),
    (r"\bmeningitis\b|\bmeningoencephalitis\b", "meningitis"),
    (r"\bbrain abscess(?:es)?\b", "brain abscess"),
    (r"\b(?:pyogenic |severe )*liver abscess(?:es)?\b", "liver abscess"),
    (r"\bosteomyelitis\b", "osteomyelitis"),
    (r"\b(?:prosthe(?:tic|sis)(?: and)? joint|joint prosthesis|orthop(?:a)?edic implant(?: associated)?|prosthesis|peri ?prosthetic(?: joint)?|prosthetic (?:knee|hip)|prothetic joint|arthroplasty) infections?\b|^pji(?: \(\w+\))?$", "prosthetic joint infection"),
    (r"\bseptic arthritis\b", "septic arthritis"),
    (r"\bsurgical (?:site|wound) infections?\b|\binfection of surgical site\b|^ssi$", "surgical site infection"),
    (r"\bdiabetic ?foot(?=\b|ulcer)(?:ulcer)?(?: ulcers?| infections?| wounds?)*", "diabetic foot"),
    (r"\bnecroti[sz]ing fasciitis\b", "necrotizing fasciitis"),
    (r"\b(?:skin(?:,|/| and| or)? ?(?:soft|toft)[ -]?(?:tissues?)?(?: structure)?|skin/soft tissue|soft tissue) infections?\b|\bssti\b|\bcellulitis\b|\berysipelas\b|\bimpetigo\b|\bskin abscess(?:es)?\b|\bpyoderma(?:titis)?\b", "skin and soft tissue infection"),
    (r"\bskin infect\w*\b", "skin infection"),
    (r"\bwound infections?\b|\binfected wounds?\b", "wound infection"),
    (r"\b(?:intra ?abdomina\w*|intrabdominal|abdominal(?: cavity)?|peritoneal(?: fluid)?|intra ?peritoneal) infections?\b|^iai$", "intra-abdominal infection"),
    (r"\b(?:egg |septic )?peritonitis\b", "peritonitis"),
    (r"\bappendicitis\b", "appendicitis"),
    (r"\bcholecystitis\b", "cholecystitis"),
    (r"\bcholangitis\b", "cholangitis"),
    (r"\bpancreatitis\b", "pancreatitis"),
    (r"\b(?:urinary (?:tract|track)|urinary|genitourinary) infections?\b|\binfection,? urinary tract\b|^c?utis?$|\bcystitis\b|\bpyelonephritis\b|\bcatheter associated uti\b|^complicated itu$", "urinary tract infection"),
    (r"\bu[nr]+[a-z]{3,7} ?(?:tract?s?|trakt|traty|trac|track|system) infections?\b(?<!urogenital tract infection)|\b(?:urine|bladder|kidney|renal) infections?\b|\binfections,? urinary tract\b", "urinary tract infection"),
    (r"\bbacteriuria\b", "bacteriuria"),
    (r"\burethritis\b", "urethritis"),
    (r"\bbacterial vaginosis\b|^bv$", "bacterial vaginosis"),
    (r"\b(?:vulvo)?vaginitis\b|\bvulvitis\b", "vaginitis"),
    (r"\bpyometra\b", "pyometra"),
    (r"\bendometritis\b", "endometritis"),
    (r"\bmetritis\b", "metritis"),
    (r"\bplacentitis\b", "placentitis"),
    (r"^(?:spontaneous )?abortions?$", "abortion/reproductive disorder"),
    (r"\bmastitis\b|\bintra ?mammary infections?\b", "mastitis"),
    # Airways, ear, eye, mouth
    (r"\bcystic fibr?i?ro?sis\b|\bcystic fiborsis\b|\bcf\b", "cystic fibrosis"),
    (r"\bbronchiectasis\b", "bronchiectasis"),
    (r"\bchronic obstructive pulmonary(?: disease)?\b|\bcopd\b", "chronic obstructive pulmonary disease"),
    (r"\basthma\b", "asthma"),
    (r"\bbronchitis\b", "bronchitis"),
    (r"\b(?:broncho ?|pleuro ?)?pneumonia\b|\bbronchopnuemonia\b|\b(?:vap|hap)\b", "pneumonia"),
    (r"\bempyema\b|\bpyothorax\b", "empyema"),
    (r"\b(?:pharyngitis|phayngitis)\b", "pharyngitis"),
    (r"\btonsil(?:l)?itis\b", "tonsillitis"),
    (r"\bepiglottitis\b", "epiglottitis"),
    (r"\b(?:chronic )?(?:rhino ?)?sinusitis\b", "sinusitis"),
    (r"\brhinitis\b", "rhinitis"),
    (r"\bmastoiditis\b", "mastoiditis"),
    (r"\b(?:upper |lower |low |acute )*respiratory(?: tract)? infections?\b|^[lu]rti$|^uri$|\bpulmonary infections?\b|\b(?:chest|lungs|lrt|upper resp\.?|respiratory system|bronchial) infections?\b", "respiratory infection"),
    (r"\botitis media\b", "otitis media"),
    (r"\botitis externa\b", "otitis externa"),
    (r"\botitis\b|\b(?:ear|aural|auricular) infections?\b", "otitis"),
    (r"\bkerato ?conjunctivitis\b|\bconjunctivitis\b", "conjunctivitis"),
    (r"\bkeratitis\b", "keratitis"),
    (r"\bendophthalmitis\b", "endophthalmitis"),
    (r"\b(?:ocular|eye) infections?\b", "eye infection"),
    (r"\bnoma\b", "noma"),
    (r"\bgingivitis\b|\bperiodontitis\b", "periodontal disease"),
    # Gut and liver
    (r"\bnecroti[sz]ing enteritis\b|\bnecrotic enteritis\b|\bnecro hemorrhagic enteritis\b", "necrotic enteritis"),
    (r"\bgastro ?enteritis\b|\bgas?troe?ne?t?e?ritis\b|\bgas?troenteriti?s\b|\bgastroentritis\b", "gastroenteritis"),
    (r"\bdia+r+h?o?e+r?[ai]a?l?\b(?: diseases?)?|\bdiaherria\b", "diarrheal disease"),
    (r"\bentero ?colitis\b", "enterocolitis"),
    (r"\benteritis\b", "enteritis"),
    (r"\bcrohn'?s?(?: disease)?\b|\bulcerative colitis\b|\binflammatory bowel disease\b", "inflammatory bowel disease"),
    (r"\bc(?:o)?eliac disease\b", "celiac disease"),
    (r"\b(?:peptic|gastric|duodenal|stomach) ulcers?\b(?: disease)?(?: \(?pud\)?)?", "peptic ulcer disease"),
    (r"\bintestinal metaplasia\b", "intestinal metaplasia"),
    (r"\b(?:gastric|stomach) (?:diseases?|deseases?)\b", "gastric disease, unspecified"),
    (r"\bdyspepsia\b", "dyspepsia"),
    (r"^(?:nash|nafld?|mash|masld)\b.*", "fatty liver disease"),
    (r"\bhepatitis b\b", "hepatitis B"),
    (r"\bhepatitis c\b", "hepatitis C"),
    (r"\balcoholic (?:hepatitis|liver disease)\b", "alcoholic liver disease"),
    (r"\b(?:liver )?cirrhosis\b", "liver cirrhosis"),
    # Cancer
    (r"\b(?:gastric|stomach) (?:cancer|carcinoma|adenocarcinoma|neoplasms?)\b", "gastric neoplasm"),
    (r"\b(?:colorectal|colon|rectal) (?:cancer|carcinoma|adenocarcinoma|neoplasms?)\b|^crc$", "colorectal neoplasm"),
    (r"\blung (?:cancer|carcinoma|adenocarcinoma|neoplasms?)\b", "lung neoplasm"),
    (r"\bgall ?bladder (?:cancer|carcinoma|neoplasms?|tumou?rs?)\b", "neoplasm/cancer"),
    (r"\bbladder (?:cancer|carcinoma|neoplasms?)\b", "bladder neoplasm"),
    (r"\bcervical (?:cancer|carcinoma|neoplasms?)\b", "cervical neoplasm"),
    (r"\bhepatocellular carcinoma\b|\bliver (?:cancer|neoplasms?)\b", "liver neoplasm"),
    (r"\bmelanoma\b", "melanoma"),
    (r"\bmultiple myeloma\b", "multiple myeloma"),
    (r"\bleuk(?:a)?emia\b", "leukemia"),
    (r"\blymphoma\b", "lymphoma"),
    # Other named conditions
    (r"\batopic dermatitis\b", "atopic dermatitis"),
    (r"\bhidradenitis suppurativa\b", "hidradenitis suppurativa"),
    (r"\bpsoriasis\b", "psoriasis"),
    (r"\b(?:podo ?)?dermatitis\b", "dermatitis"),
    (r"\bsarcoidosis\b", "sarcoidosis"),
    (r"\balzheimer'?s?(?: disease)?\b", "Alzheimer disease"),
    (r"\bdementia\b", "dementia"),
    (r"\bparkinson'?s?(?: disease)?\b", "Parkinson disease"),
    (r"\bschizophrenia\b", "schizophrenia"),
    (r"\bautis(?:m|tic)\b(?: spectrum)?(?: disorder)?", "autism spectrum disorder"),
    (r"\bcerebral (?:infarction|h(?:a)?emorrhage)\b|\bstroke\b|\bcerebrovascular disease\b", "stroke/cerebrovascular disease"),
    (r"\bmyocardial infarction\b|\bcoronary (?:artery disease|atherosclerosis|atherosclerotic heart disease)\b", "coronary artery disease"),
    (r"\bcardiovascular diseases?\b", "cardiovascular disease"),
    (r"\baortic aneurysms?\b", "aortic aneurysm"),
    (r"^(?:arterial |essential )?hypertension$", "hypertension"),
    (r"\b(?:type (?:1|2|i|ii) )?diabetes(?: mellitus)?\b(?:,? type (?:1|2|i|ii))?", "diabetes mellitus"),
    (r"\bchronic kidney disease\b", "chronic kidney disease"),
    (r"\bankylosing spondylitis\b", "ankylosing spondylitis"),
    (r"\brheumatoid arthritis\b|\barthritis,? rheumatoid\b", "rheumatoid arthritis"),
    (r"\barthritis\b|\bpolyarthritis\b", "arthritis"),
    (r"\balcoholism\b", "alcohol-related disorder"),
    (r"\bcataract\b", "cataract"),
    (r"\bmacular degeneration\b", "macular degeneration"),
    (r"\bmetabolic syndrome\b(?: x)?", "metabolic syndrome"),
    (r"\blemierre'?s? syndrome\b", "Lemierre syndrome"),
    (r"\bspina bifida\b", "spina bifida"),
    (r"\bhaemonchosis\b", "haemonchosis"),
    (r"\bsour skin\b(?: disease)?", "sour skin"),
    (r"^hepatitis$", "hepatitis"),
    (r"^(?:internal |perianal |cutan(?:eous)? )?abscess(?:es)?$", "abscess"),
))
_CLASSES = tuple((re.compile(pattern), label) for pattern, label in (
    (r"\b(?:stec|vtec|ehec)(?:/stec)?\b(?: infections?| disease)?|\bshiga ?toxin\w*(?: producing)? e(?:scherichia|\.)? ?coli\b(?: infections?| disease)?", "Shiga toxin-producing Escherichia coli infection"),
    (r"\b(?:nosocom\w+|h(?:ospital|opsital|ospitalar|ospilar)(?: (?:acquired|aquired|aqcuired))?|health ?care (?:associated|related)|icu acquired) infections?\b|\binfections?[,;] ?nosocomial\w*|^hai$", "healthcare-associated infection"),
    (r"\b(?:cancers?|carcinoma|neoplasms?|tumou?rs?|malignancies)\b", "neoplasm/cancer"),
    (r"^(?:respiratory|lung|pulmonary|chronic lung) diseases?$", "respiratory disease"),
    (r"\binfections?\b|\binfectious diseases?\b|\binfectious agent\b|^infec(?:ti|i)on$|^invasive disease$|\binfected with\b|\binfectissueon\b|\bstreptococcal disease\b", "infectious disease"),
))


# Read only where nothing above was found: shortened, foreign and misspelled names, and an abscess whose organ has no label of its own.
_OTHER_SPELLINGS = tuple((re.compile(pattern), label) for pattern, label in (
    (r"\bsep(?:se|sia)\b|\bsepticemic\b|\bbacteremic\b|\bseptic (?:chock|shok)\b|\bshock,? septic\b|\bsept(?:icopy|osemi|ocemi|iemi)\w*", "sepsis/bacteremia"),
    (r"\bhepatic abscess\w*|\bliver ab(?:cess|bcess|scess\w*)\b", "liver abscess"),
    (r"\blung abcess\b", "lung abscess"),
    (r"\babsces(?!sus\b)\w*|\babces\w*", "abscess"),
    (r"\bmeningitidis\b(?<!neisseria meningitidis)(?<!urethral meningitidis)|\bmenigi?tidis\b|\bmenin(?:n)?ogencephalitis\b", "meningitis"),
    (r"\bneuro ?listeriosis\b|\blisterosis\b", "listeriosis"),
    (r"\bmell?iodosis\b", "melioidosis"), (r"\bcarrion'?s? disease\b", "bartonellosis"), (r"\bpasteu?rel+(?:osis|losis)\b|\bpasterullosis\b", "pasteurellosis"),
    (r"^brucellios$|\bundulant fever\b", "brucellosis"), (r"\bdipht?eria\b|\bdiptheria\b", "diphtheria"), (r"\bsyphils\b", "syphilis"), (r"\btuber?colu?sis\b", "tuberculosis"),
    (r"^sars cov 2$|^covid$", "COVID-19"),
    (r"^crs[sw]np$|\bchronic synusitis\b", "sinusitis"), (r"^hus patient$", "hemolytic uremic syndrome"),
    (r"\bdyrrah\b|\bdiarrhoea ?\d+$|\bdiahrea\b|\bdiharrea\b", "diarrheal disease"), (r"\bsalmonellose\b|\bgastro entrite salmonella\b|\bsalmonella gastroenteriti\w*", "salmonellosis"), (r"\bgastroenteriti(?:dis|des)\b", "gastroenteritis"),
    (r"\bbron?cho?pe?n?e?umoni\w*|\bbroncopenumonia\b|\bbronchopenumonia\b|\bp(?:en|ne|le|l)umon(?:ia|iae|ae|aie)\b(?<!klebsiella pneumoniae)(?<!streptococcus pneumoniae)(?<!k\. pneumoniae)(?<!mycoplasma pneumoniae)(?<!^pneumoniae)|^neumonia$|\bpleurop\w*monia\w*|\bplueropneumonia\b", "pneumonia"),
    (r"\bnecroti[sz]ing fasc[ei]*i?tis\b|\bfasciitis, necrotizing\b", "necrotizing fasciitis"), (r"^nsti$|\bcellul+iti?[se]\b|\bpyodermi(?:e|a)\b", "skin and soft tissue infection"),
    (r"\bleu[ck](?:a?em|am)ia\b", "leukemia"), (r"\bmultiplr myeloma\b", "multiple myeloma"), (r"\bnon hodgkin lym[pf]\w*", "lymphoma"),
    (r"\bmalignan(?:cy|cies|t disease)\b|\b(?:\w*sarcoma|cholangiocarcinoma|neuroblastoma|meningiomas?|gliomas?|neuroglioma|seminoma)\b|\bsquamous cell carcinom\w*", "neoplasm/cancer"),
    (r"\bintracerebral h(?:a)?emorrhage\b|\b(?:brain|cerebellar|basal ganglia|thalamic|brainstem) h(?:a)?emorrhage\b|\bcerebro ?vascular accident\b|\bbrain infarction\b", "stroke/cerebrovascular disease"),
    (r"^diabetic$|\bdiabetic (?:keto\w+|mellitus)\b|\bdiabets mellitus\b", "diabetes mellitus"), (r"\bdiabetec foot\b|\bdfu\b", "diabetic foot"),
    (r"\b(?:chronic renal failure|chronic kidney failure|ckd|end stage (?:renal|kidney) (?:disease|failure))\b", "chronic kidney disease"),
    (r"\b(?:upper |lower )?respiratory(?: tract)? disease\b", "respiratory disease"), (r"\bpyometritis\b", "pyometra"), (r"\bkeratits\b", "keratitis"),
))


def _clean(value: Any) -> str:
    text = re.sub(r"[_\-–\s]+", " ", str(value or "").strip().lower().replace("’", "'"))
    return "" if text in _MISSING else text


def diseases_in(value: Any) -> list[str]:
    """Every disease named in the text, most specific names first."""
    text = _clean(value)
    found: list[str] = []
    if _NTM.search(text):
        found.append("nontuberculous mycobacterial disease")
        text = _NTM.sub(" ", text)
        text = re.sub(r"\bmycobacteri\w*|\bpulmonary disease\b|\blung disease\b|\binfections?\b", " ", text)
    text = _NEGATED.sub(" ", text)
    for rules in (_RULES, _CLASSES):
        if rules is _CLASSES and found:
            break
        for pattern, label in rules:
            if pattern.search(text):
                found.append(label)
                text = pattern.sub(" ", text)
                if rules is _CLASSES:
                    break
    found = list(dict.fromkeys(found)) or [label for pattern, label in _OTHER_SPELLINGS if pattern.search(text)][:1]
    if not found:
        found = list(dict.fromkeys(label for pattern, label in NEW_ILLNESSES if pattern.search(text)))
    # "Salmonella infection" or "lung infection" beside a named disease adds nothing to it.
    # The infection comes before a long-term illness of the same patient, since the genome is of a bacterium.
    named = [name for name in found if name not in _WEAK]
    if "respiratory infection" in found and named and all(name in _LONG_TERM for name in named):
        return ["respiratory infection"]
    return named if named else found


_WELL = re.compile(r"\b(no (?:known |apparent )?disease|disease[- ]?free|non ?diseased|not diseased)\b|\bno (?:sepsis|infections?|symptoms?)\b")


def finalize_host_disease(row: dict[str, Any], *, broad: Any, ontology_ids: Mapping[str, str]) -> None:
    label = str(row.get("Host_Disease_SD") or "").strip()
    health = re.sub(r"^diseased?\s*[:;]\s*", "", _clean(row.get("Host Health State")))
    stated = f'{_clean(row.get("Host Disease"))} ; {health}'
    if str(row.get("Host_Health_State_SD") or "").startswith("diseased") and _WELL.search(stated):
        # "No disease" and "no sepsis" contain a disease word.
        _set(row, "Host_Health_State_SD", "healthy" if _WELL.search(stated)[1] else "", "negated_disease_corrected", broad, ontology_ids)
    submitted = _clean(row.get("Host Disease")) or ("" if _NOT_STATED.search(health) else health if diseases_in(health) else "")
    source = _clean(row.get("Isolation Source"))
    evidence = submitted or source
    if label and _NEGATED.search(evidence) and label not in diseases_in(evidence):
        # The words gave the opposite of what was submitted.
        named = [name for name in diseases_in(evidence) if name not in GENERIC]
        _set(row, "Host_Disease_SD", named[0] if len(named) == 1 else "", "negated_disease_corrected", broad, ontology_ids)
        return
    if label == "colitis" and re.search(r"\bulcerative colitis\b", evidence):
        _set(row, "Host_Disease_SD", "inflammatory bowel disease", "named_disease_review", broad, ontology_ids)
        return
    if label and label not in GENERIC:
        return
    text = submitted if not label else evidence
    if not text:
        return
    if re.fullmatch(r"asymptomatic bacteriuria|asb", text):
        _set(row, "Host_Disease_SD", "bacteriuria", "named_disease_review", broad, ontology_ids)
        return
    if _NOT_STATED.search(text):
        return
    species = " ".join(str(row.get("Organism Name") or "").split()[:2])
    if submitted and species in _OF_SPECIES:
        invasive, infection = _OF_SPECIES[species]
        name = invasive if _INVASIVE.search(correct_spelling(submitted)) else infection if _STREPTOCOCCAL.search(submitted) else ""
        if name and name != label:
            _set(row, "Host_Disease_SD", name, "disease_and_species", broad, ontology_ids)
        if name:
            return
    named = diseases_in(text) or diseases_in(correct_spelling(text))
    if named and named[0] in GENERIC:
        named = [name for name in diseases_in(correct_spelling(text)) if name not in GENERIC] or named
    if label and submitted and source and not (len(named) == 1 and named[0] not in GENERIC) and not _NEGATED.search(source):
        # "MRSA infection" as the disease and "skin and soft tissue infection" as the source: the source is more specific.
        named = [name for name in diseases_in(correct_spelling(source)) if name not in GENERIC]
    if len(named) != 1 or named[0] == label or (label and named[0] in GENERIC):
        return
    name = named[0]
    if label and name in {"injury", "burn", "respiratory failure"}:
        return  # An infection of an injury stays an infection.
    if name == "cholera" and str(row.get("Host_Class") or "") == "Aves":
        name = "fowl cholera"
    _set(row, "Host_Disease_SD", name, "named_disease_review", broad, ontology_ids)
