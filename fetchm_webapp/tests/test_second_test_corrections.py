import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from final_labels import KNOWN_SAMPLES  # noqa: E402
from host_disease import diseases_in  # noqa: E402
from second_test_corrections import _SAMPLES, agreed_choices, better_host, correct, food_host, health_of, names_no_host  # noqa: E402


class SecondTestCorrectionsTest(unittest.TestCase):
    def test_one_food_names_one_species(self):
        for source, expected in (
            ("raw almond", "Prunus dulcis"), ("frozen avocado pulp", "Persea americana"), ("sliced cooked ham manual", "Sus scrofa"), ("Hogs", "Sus scrofa"), ("beef carcass chilled for 4h", "Bos taurus"), ("cilantro", "Coriandrum sativum"),
            ("Mix pork+beef meat", ""), ("chicken and tomato", ""), ("Almond orchard soil", ""), ("tomato root", ""), ("pig farm", ""), ("beef extract agar", ""), ("Gulf of Mexico near Corn Island", ""), ("fresh husk tomatoes", ""), ("lesion on tomato", ""), ("sea cucumber", ""), ("Holy basil", ""), ("black cumin", ""), ("Drinking trough for cows", ""),
        ):
            self.assertEqual(expected, food_host({"Isolation Source": source}), source)
        self.assertEqual("Sus scrofa", food_host({"Isolation Source": "sliced cooked ham manual style, vacuum packed", "Submitted Source Type": "food"}))
        self.assertEqual("", food_host({"Isolation Source": "raw almond", "Host": "Homo sapiens"}))
        self.assertEqual("", food_host({"Isolation Source": "beef", "Submitted Source Type": "environmental"}))

    def test_words_that_are_no_host(self):
        for source in ("Mushroom compost", "nut cracker", "mixed forest near oak tree", "spent irrigation water from alfalfa sprout", "cattle slaughterhouse sink"):
            self.assertTrue(names_no_host({"Isolation Source": source}), source)
        self.assertFalse(names_no_host({"Isolation Source": "near the bark of the dead tree"}))
        self.assertFalse(names_no_host({"Isolation Source": "nut cracker", "Host": "Nucifraga"}))

    def test_better_host(self):
        self.assertEqual("Palinuridae", better_host({"Isolation Source": "frozen rock lobster tail"}, "Nephropidae"))
        self.assertEqual("", better_host({"Isolation Source": "lobster"}, "Nephropidae"))

    def test_illnesses(self):
        for text, expected in (
            ("High blood pressure", ["hypertension"]), ("CAP", ["pneumonia"]), ("Encephalorrhagia", ["stroke/cerebrovascular disease"]), ("blast injury", ["injury"]), ("burn wound", ["burn"]), ("Airsacculitis", ["airsacculitis"]),
            ("burn wound infection", ["wound infection"]), ("burnished", []), ("capsule", []), ("pneumonia, respiratory failure", ["pneumonia"]),
        ):
            self.assertEqual(expected, diseases_in(text), text)

    def test_health(self):
        self.assertEqual("diseased", health_of({"Host_Health_State_SD": "healthy", "Host Health State": "non healthy"}))
        self.assertEqual("", health_of({"Host_Health_State_SD": "diseased", "Host_Health_State_SD_Method": "disease_inference", "Host Disease": "Non-cystic fibrosis"}))
        self.assertIsNone(health_of({"Host_Health_State_SD": "diseased", "Host_Health_State_SD_Method": "disease_inference", "Host Disease": "Non-cystic fibrosis bronchiectasis"}))

    def test_only_a_hospital(self):
        for source, expected in (("Hospital waste water", ["hospital wastewater"]), ("Non-hospital wastewater", [])):
            written = []
            correct({"Isolation Source": source, "Sample_Type_SD": "wastewater"}, lambda column, label, *_: written.append(label), None, {}, ())
            self.assertEqual(expected, written, source)

    def test_agreed_choices(self):
        def new(**row):
            written = {}
            agreed_choices(row, lambda column, label, *_: written.update({column: label}))
            return written
        ill = {"Host_Disease_SD": "gastroenteritis", "Host Disease": "Salmonella gastroenteritis", "Organism Name": "Salmonella enterica"}
        self.assertEqual({"Host_Disease_SD": "salmonellosis"}, new(**ill))
        self.assertEqual({}, new(**{**ill, "Host Disease": "gastroenteritis"}))
        self.assertEqual({}, new(**{**ill, "Organism Name": "Escherichia coli"}))
        salt = {"Isolation_Source_SD": "geothermal/geologic environment", "Isolation Source": "brine pool"}
        self.assertEqual({}, new(**salt))
        self.assertEqual({"Isolation_Source_SD": "marine/coastal environment"}, new(**salt, **{"Environment (Broad Scale)": "marine biome"}))
        self.assertEqual({}, new(**{**salt, "Isolation Source": "cryopeg brine", "Environment (Local Scale)": "sea coast"}))
        animal = {"Isolation_Source_SD": "animal clinical material", "Source_Category_SD": "Animal", "Sample_Type_SD": "urine", "Isolation Source": "urine", "Host": "Canis lupus familiaris"}
        self.assertEqual({"Isolation_Source_SD": "animal-associated material"}, new(**animal))
        for more in ({"Host_Disease_SD": "urinary tract infection"}, {"Host_Health_State_SD": "diseased"}, {"Submitted Animal Environment": "veterinary facility or diagnostic laboratory"}, {"Isolation Source": "clinical urine"}, {"Sample_Type_SD": "pus/abscess material"}):
            self.assertEqual({}, new(**{**animal, **more}), more)

    def test_samples_are_known(self):
        self.assertFalse({right for _, _, right in _SAMPLES if right} - set(KNOWN_SAMPLES))


if __name__ == "__main__":
    unittest.main()
