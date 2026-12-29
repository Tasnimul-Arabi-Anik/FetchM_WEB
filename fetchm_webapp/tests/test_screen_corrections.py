import unittest

import screen_corrections as screen
from final_labels import KNOWN_SAMPLES


class ScreenCorrectionsTest(unittest.TestCase):
    def fixed(self, **row):
        written = {}

        def write(column, label, *_):
            written[column] = row[column] = label
        row = {key.replace("__", " "): value for key, value in row.items()}
        screen.correct(row, write, lambda label: label, {})
        return written

    def test_hosts(self):
        for row, present, name in (
            ({"Isolation Source": "oyster"}, "", "Ostreidae"), ({"Isolation Source": "oyster mushroom"}, "", ""), ({"Isolation Source": "shrimp paste"}, "", ""), ({"Isolation Source": "urine (Canis lupus familaris)"}, "Canis lupus", "Canis lupus familiaris"),
            ({"Environment Medium": "tomato", "Isolation Source": "rhizosphere metagenome"}, "", "Solanum lycopersicum"), ({"Environment Medium": "tomato"}, "", ""), ({"Isolation Source": "Tank milk", "Submitted Food Product": "bovine"}, "", "Bos taurus"),
            ({"Isolation Source": "oyster", "Host": "Homo sapiens"}, "", ""),
        ):
            self.assertEqual(name, screen.screened_host(row, present), row)
        self.assertTrue(screen.screened_no_host({"Isolation Source": 'Woody debris ("hog fuel")'}))
        self.assertFalse(screen.screened_no_host({"Isolation Source": "hog"}))

    def test_the_germ_named_in_the_illness(self):
        row = {"Host_Disease_SD": "gastroenteritis", "Host Disease": "Shigella gastroenteritis", "Organism Name": "Shigella sonnei", "Source_Category_SD": "Human"}
        self.assertEqual("shigellosis", self.fixed(**row)["Host_Disease_SD"])
        self.assertEqual({}, self.fixed(**{**row, "Organism Name": "Escherichia coli"}))
        self.assertEqual({}, self.fixed(**{**row, "Host Disease": "gastroenteritis"}))

    def test_illness_in_the_source(self):
        ill = lambda source, **more: self.fixed(**{"Isolation Source": source, "Source_Category_SD": "Human", "Sample_Type_SD": "biopsy/tissue", **more}).get("Host_Disease_SD", "")
        self.assertEqual("neoplasm/cancer", ill("nasopharyngeal carcinoma"))
        self.assertEqual("colorectal neoplasm", ill("resected colorectal tumor"))
        self.assertEqual("", ill("normal tissue adjacent to colorectal tumor"))
        self.assertEqual("", ill("lung carcinoma cell line"))
        self.assertEqual("abscess", ill("abscess/pus"))

    def test_samples_and_settings(self):
        new = self.fixed(**{"Isolation Source": "sediment", "Environment (Broad Scale)": "Freshwater", "Environment (Local Scale)": "Standing freshwater", "Sample_Type_SD": "sediment", "Isolation_Source_SD": "freshwater/inland water", "Source_Category_SD": "Natural environment"})
        self.assertEqual({"Sample_Type_SD": "lake/pond sediment"}, new)
        new = self.fixed(**{"Isolation Source": "canine", "Submitted Animal Environment": "feces", "Source_Category_SD": "Animal", "Sample_Type_SD_Method": screen.METHOD})
        self.assertEqual({"Sample_Type_SD": "feces/stool", "Isolation_Site_SD": "gastrointestinal tract", "Isolation_Source_SD": "animal-associated material"}, new)
        new = self.fixed(**{"Isolation Source": "recto-vaginal", "Source_Category_SD": "Human", "Sample_Type_SD": "vaginal specimen", "Isolation_Site_SD": "urogenital tract", "Isolation_Source_SD": "human clinical material"})
        self.assertEqual({"Sample_Type_SD": "swab (several body sites)", "Isolation_Site_SD": ""}, new)

    def test_labels_are_ours(self):
        for label in ("lake/pond sediment", "river/stream sediment", "marine sediment", "agricultural soil", "forest soil", "desert soil/sand", "mine drainage", "plant tissue", "vegetable (type not stated)", "environmental material (type not stated)", "swab (several body sites)", "crude oil/hydrocarbon", "ice/snow"):
            self.assertIn(label, KNOWN_SAMPLES)


if __name__ == "__main__":
    unittest.main()
