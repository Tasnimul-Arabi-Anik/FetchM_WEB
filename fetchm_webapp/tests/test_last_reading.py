import unittest

import last_reading as last
from app import normalize_managed_metadata_row
from final_labels import KNOWN_SAMPLES


def labels(**fields):
    row = {"Assembly Accession": "GCA_000000001.1", "Organism Name": "Escherichia coli", **{name.replace("_", " "): value for name, value in fields.items()}}
    return normalize_managed_metadata_row(row, force_standardization=True)[0]


class LastReadingTests(unittest.TestCase):
    def test_only_known_sample_labels(self):
        for table in (last._SPECIMENS, last._FOOD, last._PLANT_FOOD, last._ANIMAL_FOOD, last._FARM):
            self.assertFalse({label for _, label in table} - set(KNOWN_SAMPLES))
        self.assertFalse({right for _, _, right in last._WRONG if right} - set(KNOWN_SAMPLES))

    def test_misspelled_and_foreign_specimens(self):
        for source, sample in (("boold", "blood"), ("Mittelohr", "ear specimen"), ("Punktat Abszeß", ""), ("uriine", "urine"), ("vomitus", "gastric contents"), ("marcapasos", "medical device/catheter")):
            if sample:
                self.assertEqual(labels(Host="Homo sapiens", Isolation_Source=source)["Sample_Type_SD"], sample, source)

    def test_food_and_farm(self):
        self.assertEqual(labels(Isolation_Source="bulgarian yoghourt", Submitted_Source_Type="food")["Sample_Type_SD"], "yogurt/fermented milk")
        self.assertEqual(last._empty_sample({"Source_Category_SD": "Animal or animal food (not stated)", "Isolation Source": "chicken yaktori"}), "chicken meat")

    def test_things_are_surfaces_but_water_and_hands_are_not(self):
        for text in ("broken prep cooler handle", "ward, drawer handle", "crash trolley", "bed curtain", "chopping block"):
            self.assertTrue(last._THING.fullmatch(text) and not last._NOT_THING.search(text), text)
        for text in ("water table", "hand soap", "farm water", "dairy farm", "hospital", "feed rack"):
            self.assertFalse(last._THING.fullmatch(text) and not last._NOT_THING.search(text), text)

    def test_places_are_not_body_parts(self):
        self.assertEqual(labels(Isolation_Source="sediment from river mouth")["Isolation_Site_SD"], "")
        self.assertEqual(labels(Host="Homo sapiens", Isolation_Source="mouth of a patient")["Isolation_Site_SD"], "oral cavity")

    def test_hosts(self):
        self.assertEqual(labels(Isolation_Source="corn beef brisket")["Host_SD"], "Bos taurus")
        self.assertEqual(labels(Isolation_Source="smoked ham on wheat sandwich")["Host_SD"], "")
        self.assertEqual(labels(Host="Leucaena sp.")["Host_SD"], "Leucaena")

    def test_illness(self):
        row = labels(Host="Homo sapiens", Isolation_Source="sputum", Host_Disease="Cystic fribosis")
        self.assertEqual((row["Host_Disease_SD"], row["Host_Health_State_SD"]), ("cystic fibrosis", "diseased"))
        self.assertEqual(labels(Host="Homo sapiens", Isolation_Source="stool", Host_Disease="No diarrhoea")["Host_Health_State_SD"], "")


if __name__ == "__main__":
    unittest.main()
