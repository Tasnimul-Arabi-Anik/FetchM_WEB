import csv
import re
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app import harmonize_collection_date_metadata, impossible_collection_year, recover_country_from_secondary_text
from everyday_words import corrected_label
from final_labels import sample_type
from host_names import corrected_host, scientific_label

FOOD, PRODUCE, PLACE, HUMAN = "food/food product", "plant/produce food product", "food processing environment", "human material (clinical status not stated)"
HOSPITAL, SOIL, BUILT = "healthcare-associated environment", "soil/terrestrial environment", "built environment"


def host(label, text, submitted=True, method="cleaned_match"):
    row = {"Host": text if submitted else "", "Isolation Source": "" if submitted else text}
    return corrected_host(row, {"Host_SD": label, "Host_TaxID": "1", "Host_SD_Method": method if submitted else f"context_{method}"}, text)["Host_SD"]


def source(text, label, host_name="", phylum=""):
    return corrected_label({"Isolation Source": text, "Isolation_Source_SD": label, "Host_SD": host_name, "Host_TaxID": "1" if host_name else "", "Host_Phylum": phylum, "Host": host_name})


class HostWords(unittest.TestCase):
    def test_the_whole_name_decides(self):
        for label, text, expected in (
            ("Panthera leo", "sea lion", "Otariidae"), ("Panthera leo", "lion-tailed macaque", "Macaca silenus"), ("Panthera leo", "mountain lion", "Puma concolor"), ("Canis lupus familiaris", "Prairie dog", "Cynomys"),
            ("Canis lupus familiaris", "racoon dog", "Nyctereutes procyonoides"), ("Bos taurus", "brown headed cow bird", "Molothrus ater"), ("Homo sapiens", "Hu sheep", "Ovis aries"), ("Panda", "panda", "Ailuropoda melanoleuca"),
            ("Cardinal", "cardinal", "Cardinalis cardinalis"), ("Rhizophagus sp.", "Rhizophagus sp.", "Rhizophagus"), ("Kali", "Kali sp.", "Salsola"), ("Yarrow", "Yarrow", "Achillea millefolium"), ("Cyprinus carpio", "Big head carp", "Hypophthalmichthys nobilis"), ("Aves", "poultry flies", "Diptera"),
            ("Elephantidae", "elephant seal", "Mirounga"), ("Canis lupus familiaris", "Bologna, hot dogs, sausage-like products", ""), ("Sus scrofa", "pig feed", ""),
        ):
            self.assertEqual(expected, host(label, text), text)

    def test_in_the_isolation_source(self):
        for label, text, expected in (
            ("Homo sapiens", "swab sample of gingival sulcus (mouth) from 5 year old male Dolphin_J", "Delphinidae"), ("Homo sapiens", "soil adjacent to human cadaver hip", ""), ("Homo sapiens", "whole grain oatmeal infant cereal", ""),
            ("Homo sapiens", "Sink in the patient toilet", ""), ("Homo sapiens", "Hospital patient environment, Montpellier", ""), ("Laridae", "Gull Lake", ""), ("Phoenix", "aircraft hangar in Phoenix, Arizona", ""),
            ("Zea mays", "corn snake (faeces)", "Pantherophis guttatus"), ("Camellia sinensis", "chamomile tea", "Matricaria chamomilla"), ("Culicidae", "non mosquito Diptera host", "Diptera"), ("Viridiplantae", "Beef plant after final wash", ""),
        ):
            self.assertEqual(expected, host(label, text, submitted=False), text)

    def test_the_form_for_people(self):
        human = {"Host_SD": "Homo sapiens", "Host_TaxID": "9606", "Host_SD_Method": "submitted_package"}
        self.assertEqual("", corrected_host({"Environment (Broad Scale)": "Environment", "Environment (Local Scale)": "dairy cattle farm", "Environment Medium": "environment - soil"}, human, "")["Host_SD"])
        self.assertEqual("Homo sapiens", corrected_host({"Environment (Broad Scale)": "Human gut", "Environment (Local Scale)": "hospital", "Environment Medium": "feces"}, human, "")["Host_SD"])

    def test_right_hosts_stay(self):
        for label, text, submitted in (
            ("Homo sapiens", "blood of patient", False), ("Homo sapiens", "feces of infant fed with formula", False), ("Homo sapiens", "patient room 4, sputum", False), ("Homo sapiens", "patient", True), ("Panthera leo", "lion", True),
            ("Canis lupus familiaris", "dog", True), ("Sus scrofa", "pig farm", True), ("Camellia sinensis", "green tea powder", False), ("Panthera leo", "Lion cub", True), ("Gallus gallus", "chicken", True), ("Viridiplantae", "plant", True),
        ):
            self.assertEqual(label, host(label, text, submitted), text)

    def test_twice_is_the_same(self):
        for label, text in (("Panthera leo", "sea lion"), ("Canis lupus familiaris", "prairie dog"), ("Sus scrofa", "guinea pig")):
            self.assertEqual(host(label, text), host(host(label, text), text))

    def test_one_scientific_name_for_one_number(self):
        self.assertEqual(("Daucus carota", "4039"), tuple(scientific_label({"Host_SD": "carrot", "Host_TaxID": "4039"})[key] for key in ("Host_SD", "Host_TaxID")))
        self.assertEqual("Apium graveolens", scientific_label({"Host_SD": "Celery", "Host_TaxID": "117781"})["Host_SD"])

    def test_the_file_is_sound(self):
        with (ROOT / "standardization" / "host_word_corrections.csv").open(encoding="utf-8", newline="") as handle:
            for row in csv.DictReader(handle):
                re.compile(row["pattern"])
                self.assertEqual(bool(row["name"]), row["taxid"].isdigit(), row)


class SourceWords(unittest.TestCase):
    def test_corrected(self):
        for text, label, name, phylum, expected in (
            ("overbed table", HUMAN, "Homo sapiens", "Chordata", HOSPITAL), ("patient bed zone", "clinical/host-associated material", "", "", HOSPITAL), ("household surface", HUMAN, "Homo sapiens", "Chordata", BUILT),
            ("vegetable soil", PRODUCE, "", "", SOIL), ("food industry environment", FOOD, "", "", PLACE), ("floor from pork processing chain", "pork/meat product", "", "", PLACE), ("cold storage-dairy walkin cooler floor", "dairy food", "", "", PLACE),
            ("toilet/hopper water", "groundwater/subsurface", "", "", BUILT), ("dam", PLACE, "", "", "freshwater/inland water"), ("sewage processing plant", PLACE, "", "", "wastewater/organic waste"),
            ("kombucha tea", "water (type not stated)", "", "", "fermented food/beverage"), ("walnut tree", PRODUCE, "Juglans regia", "Streptophyta", "plant-associated material"), ("beef plant conveyer belts", "plant-associated material", "", "", PLACE),
            ("eye shadow", "clinical/host-associated material", "", "", "environmental material"), ("north pacific", BUILT, "", "", "marine/coastal environment"), ("exercise ball , facility 2000", HUMAN, "Homo sapiens", "Chordata", HOSPITAL), ("salmon fillet", "meat product", "", "", "seafood/aquatic food product"), ("fresh crab meat", "meat product", "", "", "seafood/aquatic food product"), ("tuna salad", PRODUCE, "", "", FOOD), ("ham cheese sandwich", "dairy food", "", "", FOOD),
            ("fish meal", "seafood/aquatic food product", "", "", "animal feed"), ("dairy goats with persistent mastitis", "dairy food", "Capra hircus", "Chordata", "animal clinical material"), ("poultry manure", "environmental material", "Aves", "Chordata", "agricultural environment"),
            ("abscess of amazon freshwater dolphin", "freshwater/inland water", "Inia geoffrensis", "Chordata", "animal clinical material"), ("bedding", HOSPITAL, "Bos taurus", "Chordata", "agricultural environment"),
        ):
            self.assertEqual(expected, source(text, label, name, phylum), text)

    def test_nothing_else_moves(self):
        for text, label, name, phylum in (
            ("retail table eggs", "egg product", "", ""), ("fermented table olives", "fermented food/beverage", "Olea europaea", "Streptophyta"), ("bulk tank milk", "dairy food", "", ""), ("walnut", PRODUCE, "Juglans regia", "Streptophyta"),
            ("blood from patient", "human clinical material", "Homo sapiens", "Chordata"), ("patient sputum", "human clinical material", "Homo sapiens", "Chordata"), ("surface water", "freshwater/inland water", "", ""), ("cheese", "dairy food", "", ""),
            ("participant groin , facility 2000", HUMAN, "Homo sapiens", "Chordata"), ("hcw hand , facility 1000", HUMAN, "Homo sapiens", "Chordata"), ("frozen vegetables", PRODUCE, "", ""), ("raw dog food (salmon)", FOOD, "", ""), ("prepared meat meal", "meat product", "", ""), ("fish spice mixture", FOOD, "", ""), ("sandwich bread", FOOD, "", ""), ("powder infant formula manufacturing facility", PLACE, "", ""),
            ("ice cream sandwiches", "dairy food", "", ""), ("anaerobic digestion effluents of chicken manure", "wastewater/organic waste", "", ""), ("oyster mushroom", PRODUCE, "Pleurotus ostreatus", ""), ("bedding", HOSPITAL, "", ""), ("dam water", "freshwater/inland water", "", ""),
        ):
            self.assertIn(source(text, label, name, phylum), {"", label}, text)


class SampleTypes(unittest.TestCase):
    def kind(self, category, **fields):
        return sample_type({"Source_Category_SD": category, **{key if key.startswith("Host_") or key.endswith("_SD") else key.replace("_", " "): value for key, value in fields.items()}})[0]

    def test_a_person_has_no_plant_parts(self):
        self.assertEqual("bile", self.kind("Human", Isolation_Source="gall"))
        self.assertEqual("wound/lesion specimen", self.kind("Human", Isolation_Source="Wound Right Shoulder STEM EXPLANT"))
        self.assertEqual("gut content", self.kind("Human", Environment_Medium="grass", Submitted_Metagenome_Source="human gut metagenome"))
        self.assertEqual("", self.kind("Animal", Isolation_Source="Oesophageal bulbs"))
        self.assertEqual("plant stem", self.kind("Animal", Isolation_Source="Rotting Plant Stem"))

    def test_one_word_with_two_meanings(self):
        self.assertEqual("microbial mat", self.kind("Natural environment", Isolation_Source="Pustular Stromatolite A"))
        self.assertEqual("environmental surface/swab", self.kind("Animal", Isolation_Source="sponge", Host_Phylum="Chordata", Sample_Type_SD="sponge tissue"))
        self.assertEqual("", self.kind("Natural environment", Isolation_Source="crop circle (U Mkr 31)"))
        self.assertEqual("gut content", self.kind("Animal", Isolation_Source="crop", Host_SD="Gallus gallus"))

    def test_words_of_the_kitchen(self):
        self.assertEqual("spice/seasoning", self.kind("Food", Isolation_Source="chicken masala spice mixture"))
        self.assertEqual("ready-to-eat/mixed food", self.kind("Food", Isolation_Source="ham and cheese sandwich"))
        self.assertEqual("environmental surface/swab", self.kind("Environment type not stated", Isolation_Source="environmental swab floor or floor mat"))


class PlaceAndDate(unittest.TestCase):
    def test_a_sea_is_no_country(self):
        for text in ("South China Sea surficial sediment", "marine sediment from the South China Sea"):
            self.assertEqual("Pacific Ocean", recover_country_from_secondary_text(text)[0])
        self.assertEqual("Atlantic Ocean", recover_country_from_secondary_text("Gulf of Mexico")[0])
        self.assertIsNone(recover_country_from_secondary_text("Food: Turkey, ham and cheese deli sticks"))
        self.assertEqual("China", recover_country_from_secondary_text("feces, Beijing, China")[0])

    def test_no_sample_is_younger_than_its_genome(self):
        row = {"Submitted Collection Date": "2021-07-30", "Collection Date": "2021", "Assembly Release Date": "2020-07-19"}
        self.assertEqual("unknown", harmonize_collection_date_metadata(row)["Collection Date"])
        self.assertFalse(impossible_collection_year({"Submitted Collection Date": "2019-01-02", "Assembly Release Date": "2019-05-01"}, "2019"))
        self.assertTrue(impossible_collection_year({"Submitted Collection Date": "1900-01-01"}, "1900"))
        self.assertFalse(impossible_collection_year({"Submitted Collection Date": "1912", "Assembly Release Date": "2019-05-01"}, "1912"))


if __name__ == "__main__":
    unittest.main()
