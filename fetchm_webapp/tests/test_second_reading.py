import csv
import re
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from final_labels import KNOWN_SAMPLES
from host_disease import diseases_in
from host_names import corrected_host
from reviewed_labels import _corrected_word, _health, _not_about_the_host


def sample(label, text, column="Sample_Type_SD"):
    return _corrected_word({"Isolation Source": text, column: label}, column)


class SecondReading(unittest.TestCase):
    def test_words_that_look_like_a_sample(self):
        for label, text, expected in (
            ("pepper (fresh)", "Carcass wash/Pre-chill", "carcass swab/rinse"), ("pepper (fresh)", "ground red chili", "spice/seasoning"), ("pepper (fresh)", "green chili", None),
            ("crude oil/hydrocarbon", "microbial fuel cell", "bioreactor content"), ("crude oil/hydrocarbon", "Jet A-1 fuel", None), ("cold seep/deep-sea sediment", "Taman mud volcano C13", "sediment"),
            ("cold seep/deep-sea sediment", "submarine mud volcano", None), ("tree nut", "chia seed", "edible seed"), ("dust", "vacuum-packed lamb", "lamb/goat meat"), ("heart tissue", "Residence hot water heater drain valve", "environmental surface/swab"),
            ("wound exudate/discharge", "ear secretion", "ear specimen"), ("human milk", "colostrum cow", "milk"), ("gut sample (material not stated)", "crop plants", ""), ("gut sample (material not stated)", "crop", None),
        ):
            self.assertEqual(expected, sample(label, text), text)

    def test_a_palm_is_a_tree_or_a_hand(self):
        for text, expected in (("sludge from palm oil mill effluent", ""), ("date palm rhizosphere", ""), ("palm swab", None), ("popliteal lymph node of steer", "organ/tissue site"), ("index patient", ""), ("index finger", None)):
            self.assertEqual(expected, sample("skin/body surface", text, "Isolation_Site_SD"), text)

    def test_the_list_is_sound(self):
        with (ROOT / "standardization" / "sample_word_corrections.csv").open(encoding="utf-8", newline="") as handle:
            for row in csv.DictReader(handle):
                re.compile(row["pattern"])
                self.assertIn(row["field"], {"Sample_Type_SD", "Isolation_Site_SD"})
                if row["field"] == "Sample_Type_SD":
                    self.assertTrue(row["label"] in KNOWN_SAMPLES and row["name"] in KNOWN_SAMPLES | {""} if isinstance(KNOWN_SAMPLES, (set, frozenset)) else True, row)
                    self.assertNotEqual(row["label"], row["name"])

    def test_diseases(self):
        for text, expected in (
            ("Gall bladder cancer", ["neoplasm/cancer"]), ("bladder cancer", ["bladder neoplasm"]), ("Paratyphoid in pigeons", ["salmonellosis"]), ("paratyphoid fever", ["paratyphoid fever"]), ("Urine infection", ["urinary tract infection"]),
            ("M. abscessus lung disease", ["nontuberculous mycobacterial disease"]), ("Mycobacterium abscessus", []), ("Dental Abscess", ["abscess"]), ("Hepatic abscess", ["liver abscess"]), ("Intramammary infection", ["mastitis"]),
            ("hospital infection", ["healthcare-associated infection"]), ("Infections, nosocomial", ["healthcare-associated infection"]), ("PJI or Acnes vulgaris", []), ("Klebsiella pneumoniae", []), ("Pneumoniae", []), ("Haemophilus influenzae", []), ("influenza", ["influenza"]),
            ("Aural infection", ["otitis"]), ("Septic chock", ["sepsis/bacteremia"]), ("Neurolisteriosis", ["listeriosis"]), ("chronic renal failure", ["chronic kidney disease"]),
        ):
            self.assertEqual(expected, diseases_in(text), text)

    def test_health_is_about_the_host(self):
        self.assertTrue(_not_about_the_host({"Host_Health_State_SD": "healthy", "Isolation Source": "control soil", "Source_Category_SD": "Natural environment"}))
        self.assertTrue(_not_about_the_host({"Host_Health_State_SD": "healthy", "Host Disease": "none provided", "Source_Category_SD": "Human"}))
        self.assertFalse(_not_about_the_host({"Host_Health_State_SD": "healthy", "Host Disease": "none", "Source_Category_SD": "Human"}))
        self.assertTrue(_not_about_the_host({"Host_Health_State_SD": "diseased", "Isolation Source": "non-CF sputum", "Source_Category_SD": "Human"}))
        self.assertEqual("diseased", _health({"Host Health State": "ill", "Source_Category_SD": "Human"}))
        self.assertEqual("healthy", _health({"Host Health State": "healty", "Source_Category_SD": "Human"}))

    def test_hosts(self):
        for label, text, expected in (
            ("", "land crag", "Gecarcinidae"), ("", "Fragaria × ananassa", "Fragaria x ananassa"), ("Viridiplantae", "cheese curds from cheese plant", ""), ("Viridiplantae", "Trifolium sp.", "Trifolium"), ("Capsicum", "ghost pepper cheese", ""),
            ("Capsicum", "ground black pepper", "Piper nigrum"), ("Phaseolus", "sour bean curd", "Glycine max"), ("Poaceae", "sandy loam; mixed grass prairie", ""), ("Poaceae", "grass", "Poaceae"), ("Salmonidae", "Salmon processing facility", ""), ("Salmonidae", "salmon", "Salmonidae"),
        ):
            host = {"Host_SD": label, "Host_TaxID": "1" if label else "", "Host_SD_Method": "cleaned_match" if label else "unmapped"}
            self.assertEqual(expected, corrected_host({"Host": text}, host, text)["Host_SD"], text)


if __name__ == "__main__":
    unittest.main()
