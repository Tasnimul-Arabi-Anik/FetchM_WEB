import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from final_labels import KNOWN_SAMPLES  # noqa: E402
from host_disease import diseases_in  # noqa: E402
from second_test_corrections import _SAMPLES, better_host, correct, food_host, health_of, names_no_host  # noqa: E402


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

    def test_samples_are_known(self):
        self.assertFalse({right for _, _, right in _SAMPLES if right} - set(KNOWN_SAMPLES))


if __name__ == "__main__":
    unittest.main()
