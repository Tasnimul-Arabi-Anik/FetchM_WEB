import unittest

import screen_gaps as gaps
from final_labels import KNOWN_SAMPLES


class ScreenGapsTest(unittest.TestCase):
    def fixed(self, source="", **row):
        written, row = {}, {"Isolation Source": source, **{key.replace("__", " "): value for key, value in row.items()}}

        def write(column, label, *_):
            written[column] = row[column] = label
        gaps.correct(row, write, lambda label: label, {})
        return written

    def test_hosts(self):
        host = lambda source, present="", **more: gaps.named_host({"Isolation Source": source, **more}, present)
        for source, name in (("frozen tuna steak", "Thunnini"), ("Peeled Deveined Shrimp", "Decapoda"), ("shrimp salad", ""), ("shrimp pond", ""), ("fresh crab meat", "Brachyura"), ("Oyster-Surface", "Ostreidae"), ("Salmon processing plant", ""), ("field baby spinach", "Spinacia oleracea"),
                             ("Maize rhizosphere", "Zea mays"), ("rhizosphere", ""), ("ICU staff rectal swab", "Homo sapiens"), ("veterinary staff rectal swab", ""), ("patient room", ""), ("hospital workers' shoes", ""), ("Food (poultry rinse)", "Aves"), ("rectal swab", "")):
            self.assertEqual(name, host(source), source)
        self.assertEqual("Bos taurus", host("cattle", "Metazoa", Host="Animal"))
        self.assertEqual("", host("cattle and pigs", "Metazoa", Host="Animal"))
        self.assertEqual("", host("cattle farm", "Metazoa", Host="Animal"))
        self.assertEqual("", host("cattle", "Aves", Host="bird"))
        self.assertEqual("", host("raw salmon", "", Host="Homo sapiens"))

    def test_samples(self):
        sample = lambda source, group="Human", **more: self.fixed(source, Source_Category_SD=group, **more).get("Sample_Type_SD")
        self.assertEqual("nasal specimen", sample("Facility F", **{"Isolation Site": "Nares"}))
        self.assertEqual("medical device/catheter", sample("Syringe driver_P96_BU15", "Healthcare environment"))
        self.assertEqual("environmental surface/swab", sample("ECG monitor_P91_BU9", "Healthcare environment"))
        self.assertIsNone(sample("leg"))
        self.assertEqual("swab (several body sites)", sample("Nose, throat inguinal swab", Sample_Type_SD="throat/oropharyngeal swab"))
        self.assertIsNone(sample("Axilla/groin swab", Sample_Type_SD="skin swab"))
        self.assertEqual("", sample("screening other than rectal", Sample_Type_SD="rectal/perianal specimen"))
        self.assertEqual("hospital wastewater", sample("hospital sewage", "Wastewater and engineered", Sample_Type_SD="sewage"))
        self.assertIsNone(sample("Non-hospital wastewater", "Wastewater and engineered", Sample_Type_SD="wastewater"))
        self.assertEqual("chicken carcass", sample("carcass", "Animal", Sample_Type_SD="carcass", Host_SD="Gallus gallus"))
        self.assertIsNone(sample("carcass", "Animal", Sample_Type_SD="carcass", Host_SD="Gallus gallus", Host_Health_State_SD="diseased"))

    def test_illnesses(self):
        ill = lambda source, stated="", present="", **more: self.fixed(source, Source_Category_SD="Human", Host_Disease_SD=present, **{"Host Disease": stated, **more}).get("Host_Disease_SD")
        self.assertEqual("abscess", ill("PERIRECTAL/ABSC"))
        self.assertEqual("pressure ulcer", ill("decubitus ulcer"))
        self.assertEqual("vibriosis", ill("stool", "Vibrio parahaemolyticus gastroenteritis", "gastroenteritis"))
        self.assertIsNone(ill("stool", "gastroenteritis", "gastroenteritis"))
        self.assertEqual("", ill("swab", "No colibacillosis symptoms", "colibacillosis"))
        self.assertIsNone(ill("healthy skin next to a burn wound"))
        self.assertEqual("mastitis", self.fixed(Source_Category_SD="Animal", **{"Environment Medium": "mastits [ENVO:00003064]"})["Host_Disease_SD"])

    def test_illnesses_in_words(self):
        ill = lambda source, group="Human", **more: self.fixed(source, Source_Category_SD=group, **more).get("Host_Disease_SD")
        self.assertEqual("mastitis", ill("mastitic milk", "Animal"))
        self.assertEqual("bacterial canker", ill("bark canker", "Plant"))
        self.assertEqual("soft rot", ill("soft rot of carrot", "Plant"))
        self.assertEqual("Clostridioides difficile infection", ill("patient with severe CDAD"))
        self.assertEqual("abscess", ill("PELVIC/ABSCESS"))
        for source in ("wound/abscess", "UC", "bloodstream", "blood culture from a patient in a burn unit", "caries-free human", "suspected mastitis"):
            self.assertIsNone(ill(source), source)
        self.assertIsNone(ill("Bivalve: Ctena cf. galapagana", "Animal"))

    def test_hosts_named_beside_the_sample(self):
        host = lambda source, **more: gaps.named_host({"Isolation Source": source, **more}, "")
        self.assertEqual("Nicotiana tabacum", host("tobacco rhizosphere soil"))
        self.assertEqual("", host("Spartina alterniflora rhizosphere"))
        self.assertEqual("Lobaria pulmonaria", host("lichen metagenome", **{"Environment (Broad Scale)": "Thallus of Lobaria pulmonaria lichen"}))
        self.assertEqual("", host("freshwater fish"))
        self.assertEqual("Actinopterygii", host("frozen whole tiger fish", **{"Submitted Source Type": "food"}))
        self.assertEqual("", host("Lake California"))

    def test_the_patient_of_the_room_is_not_the_surface(self):
        new = self.fixed("Bed control , Facility 2000", Source_Category_SD="Healthcare environment", Host_Health_State_SD="asymptomatic")
        self.assertEqual({"Sample_Type_SD": "environmental surface/swab", "Host_Health_State_SD": ""}, new)

    def test_labels_are_ours(self):
        tables = (gaps._BODY_SOURCE, gaps._BODY_FIELDS, gaps._NATURE_SOURCE, gaps._NATURE_FIELDS, gaps._PLANT_SOURCE, gaps._PLANT_FIELDS, gaps._FARM_SOURCE)
        labels = {label for table in tables for _, label in table} | {label for _, _, label in gaps._WRONG_SAMPLES} | set(gaps._CARCASS.values()) | set(gaps._SITES)
        self.assertEqual(set(), labels - set(KNOWN_SAMPLES) - {""})


if __name__ == "__main__":
    unittest.main()
