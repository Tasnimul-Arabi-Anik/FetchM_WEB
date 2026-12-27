import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app import ensure_managed_metadata_schema, extract_year_from_collection_text
from everyday_words import corrected_label
from host_names import not_this_host
from sample_material import material, words
from submitted_record import rebuild_row
from source_category import CATEGORY_BY_LABEL, host_kind

COMBINED, PLANT, SOIL, BUILT = "clinical/host-associated material", "plant-associated material", "soil/terrestrial environment", "built environment"
ENGINEERED, WASTE, FOOD, PRODUCE = "bioreactor/engineered system", "wastewater/organic waste", "food/food product", "plant/produce food product"
PLACE, MARINE, FARM, ANIMAL_CLINICAL = "food processing environment", "marine/coastal environment", "agricultural environment", "animal clinical material"
HOSTS = {"Homo sapiens": "Chordata", "Sus scrofa": "Chordata", "Bos taurus": "Chordata", "Osedax mucofloris": "Annelida", "Lates calcarifer": "Chordata", "Zea mays": "Streptophyta", "Glycine max": "Streptophyta", "Viridiplantae": "",
         "Solanum tuberosum": "Streptophyta", "Bivalvia": "Mollusca", "Acropora": "Cnidaria", "Populus alba": "Streptophyta", "Gallus gallus": "Chordata", "Steinernema": "Nematoda", "Trachemys scripta": "Chordata", "Oryza sativa": "Streptophyta", "Zostera marina": "Streptophyta"}


def row(text, label, host="", submitted=False):
    return {"Isolation Source": text, "Isolation_Source_SD": label, "Host_SD": host, "Host_TaxID": "1" if host else "", "Host_Phylum": HOSTS.get(host, ""), "Host": host if submitted else ""}


class WordsInContext(unittest.TestCase):
    def test_corrected(self):
        for text, label, host, expected in (
            ("cutting fluid", COMBINED, "", ENGINEERED), ("grinding machine coolant fluid", COMBINED, "", ENGINEERED), ("fluid of indigo fermentation", COMBINED, "", ENGINEERED),
            ("petroleum reservoir production fluid", COMBINED, "", "geothermal/geologic environment"), ("milk powder plant", PLANT, "", PLACE), ("milk powder production facility", COMBINED, "", PLACE),
            ("agricultural biogas plant", PLANT, "", WASTE), ("lab-scale biogas fermenter fed with maize silage", FOOD, "Zea mays", WASTE), ("swine waste-corn fermentation", FOOD, "Sus scrofa", ENGINEERED),
            ("anaerobic bioreactor fed on potato starch", PRODUCE, "", ENGINEERED), ("fermentation bed of a pigpen", FOOD, "", FARM), ("anaerobic digestate processed from food waste", FOOD, "", WASTE),
            ("showerhead", COMBINED, "", BUILT), ("tooth brush holder", COMBINED, "", BUILT), ("milk products", COMBINED, "", "dairy food"), ("milk product waste", COMBINED, "", WASTE), ("sick cider", COMBINED, "", "fermented food/beverage"),
            ("palm wine", COMBINED, "", "fermented food/beverage"), ("palm sap", COMBINED, "", PLANT), ("saharan soil at a palm grove", COMBINED, "", SOIL), ("honeydew of rye ear", COMBINED, "", PLANT),
            ("a wipe in the treatment room", COMBINED, "", "healthcare-associated environment"), ("sink in the patient toilet", "human clinical material", "Homo sapiens", "healthcare-associated environment"),
            ("surface sterilized stems from zea mays", SOIL, "Zea mays", PLANT), ("root nodule from soybean plant inoculated with root zone soil", SOIL, "Glycine max", PLANT), ("environmental, corn roots", "environmental material", "Zea mays", PLANT),
            ("potato rhizosphere", PRODUCE, "", PLANT), ("potato stem", PRODUCE, "Solanum tuberosum", PLANT), ("diseased strawberry", PRODUCE, "", PLANT),
            ("soil beneath a decomposing pig carcass", "pork/meat product", "", SOIL), ("ice slush from around chicken carcasses", "poultry meat/product", "", PLACE), ("coal strip mine refuse", "meat product", "", "geothermal/geologic environment"),
            ("alkaline slag dump of metallurgical processing", PLACE, "", "geothermal/geologic environment"), ("water from a biopurification tank of a wood processing plant", PLACE, "", ENGINEERED),
            ("hay", FOOD, "", "animal feed"), ("maize silage", FOOD, "Zea mays", "animal feed"), ("deep seawater", BUILT, "", MARINE), ("unchlorinated drinking water", WASTE, "", BUILT), ("shrimp larviculture water", "seafood/aquatic food product", "", FARM),
            ("airborne dust in a cattle barn", "animal or animal food (not stated)", "Bos taurus", "air"), ("chubu hospital garden soil", "healthcare-associated environment", "", SOIL),
            ("sand of a mangrove tidal flat", "animal or animal food (not stated)", "Viridiplantae", MARINE), ("tree sap", "animal or animal food (not stated)", "Viridiplantae", PLANT),
            ("seaweed", PLANT, "Viridiplantae", "alga/fungus/protist-associated material"), ("diseased fish", "seafood/aquatic food product", "Lates calcarifer", ANIMAL_CLINICAL),
            ("annelid root tissue scrapped from turkey femur", "poultry meat/product", "Osedax mucofloris", "animal-associated material"), ("live flower clams", PLANT, "Bivalvia", "animal-associated material"),
            ("drumstick ice cream", "poultry meat/product", "", "dairy food"), ("swab sample from powdered infant formula factory", "human material (clinical status not stated)", "Homo sapiens", PLACE),
        ):
            self.assertEqual(expected, corrected_label(row(text, label, host)), text)

    def test_nothing_else_moves(self):
        for text, label, host in (
            ("ground turkey", "turkey meat/product", ""), ("ground beef", "beef/meat product", ""), ("mud carp fish fillet", "seafood/aquatic food product", ""), ("ice cream", "dairy food", ""), ("potato tuber", PRODUCE, "Solanum tuberosum"),
            ("lettuce leaf", PRODUCE, ""), ("frozen banana leaves", PRODUCE, ""), ("raw diseased fish fillet", "seafood/aquatic food product", ""), ("root and rhizosphere soil", SOIL, ""), ("leaf litter", SOIL, ""), ("near roots", SOIL, ""),
            ("polymetallic nodule province sediments", MARINE, ""), ("synovial fluid", COMBINED, ""), ("wound fluid", "human clinical material", "Homo sapiens"), ("feces from toilet floor", "human material (clinical status not stated)", "Homo sapiens"),
            ("palm", "human non-clinical material", "Homo sapiens"), ("human feces in bioreactor", "human material (clinical status not stated)", "Homo sapiens"), ("lung nodule", "animal-associated material", "Bos taurus"),
            ("enrichment culture of drinking water treatment residuals", WASTE, ""), ("seawater aquarium system", ENGINEERED, ""), ("cheese", "dairy food", ""), ("soil from a paper mill", SOIL, ""),
        ):
            self.assertIn(corrected_label(row(text, label, host)), {"", label}, text)

    def test_the_named_host_is_the_source_and_the_place_only_where_it_lived(self):
        animal, sea, lake = "animal-associated material", MARINE, "freshwater/inland water"
        for text, label, host, expected in (
            ("marine", sea, "Acropora", animal), ("the red sea", sea, "Acropora", animal), ("deciduous woodland, university campus", SOIL, "Populus alba", PLANT), ("crop", FARM, "Gallus gallus", animal), ("nematodes", SOIL, "Steinernema", animal),
            ("turtle from irrigation pond", lake, "Trachemys scripta", animal), ("environmental, corn", "environmental material", "Zea mays", PLANT), ("wounds of a burned man", SOIL, "Homo sapiens", "human clinical material"),
        ):
            self.assertEqual(expected, corrected_label(row(text, label, host, True)), text)
        for text, label, host in (
            ("sea water", sea, "Acropora"), ("coral reef sediment", sea, "Acropora"), ("river water", lake, "Homo sapiens"), ("pond", lake, "Trachemys scripta"), ("rice paddy", SOIL, "Oryza sativa"), ("oryza sativa, rhizosphere soil", SOIL, "Oryza sativa"),
            ("marine intertidal mudflat", sea, "Zostera marina"), ("air", "air", "Sus scrofa"), ("hot spring", "geothermal/geologic environment", "Viridiplantae"),
        ):
            self.assertIn(corrected_label(row(text, label, host, True)), {"", label}, text)
        self.assertEqual("", corrected_label(row("marine", sea, "Acropora")), "the host was only read from other words")

    def test_twice_is_the_same(self):
        for text, label, host in (("milk powder plant", PLANT, ""), ("diseased strawberry", PRODUCE, ""), ("hay", FOOD, ""), ("tree sap", "animal or animal food (not stated)", "Viridiplantae"), ("fermentation bed", FOOD, ""), ("sink", "human material (clinical status not stated)", "Homo sapiens")):
            once = corrected_label(row(text, label, host))
            self.assertIn(once, CATEGORY_BY_LABEL)
            self.assertIn(corrected_label(row(text, once, host)), {"", once}, text)

    def test_hosts_that_only_look_like_one(self):
        for label, text in (("Canis lupus familiaris", "hot dog"), ("Cucumis sativus", "sea cucumber"), ("Phaseolus", "cocoa bean fermentation"), ("Poaceae", "grass grub"), ("Viridiplantae", "milk powder plant"), ("Viridiplantae", "oxygen-producing plant")):
            self.assertTrue(not_this_host(label, text), text)
        for label, text in (("Canis lupus familiaris", "dog"), ("Cucumis sativus", "cucumber"), ("Phaseolus", "green bean"), ("Poaceae", "grass")):
            self.assertFalse(not_this_host(label, text), text)
        self.assertEqual("other", host_kind({"Host_SD": "Viridiplantae", "Host": "microalgae", "Host_TaxID": "33090"}))
        self.assertEqual("plant", host_kind({"Host_SD": "Viridiplantae", "Host": "Plant", "Host_TaxID": "33090"}))

    def test_materials(self):
        for text, unwanted in (("tooth brush holder", "dental tissue/root canal"), ("sediment near a sperm whale carcass", "semen"), ("brain stem", "plant stem"), ("palm wine", "skin specimen"), ("sand dollar", "sand"), ("flower clams", "plant flower")):
            self.assertNotEqual(unwanted, material(words(text), True)[0], text)

    def test_through_every_step(self):
        for text, label, category in (("cutting fluid", ENGINEERED, "Wastewater and engineered"), ("Milk powder plant", PLACE, "Farm and food production"), ("Potato rhizosphere", PLANT, "Plant"), ("tooth brush holder", BUILT, "Wastewater and engineered")):
            first = ensure_managed_metadata_schema({"Isolation Source": text}, force_standardization=True)
            self.assertEqual((label, category), (first["Isolation_Source_SD"], first["Source_Category_SD"]), text)
            self.assertNotIn(first["Sample_Type_SD"], {"body fluid/aspirate (not specified)", "dental tissue/root canal"})
            again = ensure_managed_metadata_schema(dict(first))
            for column in ("Isolation_Source_SD", "Source_Category_SD", "Sample_Type_SD", "Host_SD"):
                self.assertEqual(first[column], again[column], (text, column))

    def test_a_collection_over_many_years_names_no_year(self):
        self.assertIsNone(extract_year_from_collection_text("strains from the Reference Lab collection 1984-2015"))
        self.assertIsNone(extract_year_from_collection_text("collected 2015/2023"))
        self.assertEqual("2011", extract_year_from_collection_text("collected 2011-2013")[0])
        self.assertEqual("2014", extract_year_from_collection_text("isolated in 2014 in Dhaka")[0])

    def test_an_older_file_of_submitted_details_does_not_remove_the_serotype(self):
        stored = {"Assembly Accession": "GCA_1", "Submitted Serotype": "Enteritidis", "Isolation Source": "crop"}
        self.assertEqual("Enteritidis", rebuild_row(stored, {"Isolation Source": "crop"}, assembly_columns=["Assembly Accession"])["Submitted Serotype"])
        self.assertEqual("Typhi", rebuild_row(stored, {"Submitted Serotype": "Typhi"}, assembly_columns=["Assembly Accession"])["Submitted Serotype"])


if __name__ == "__main__":
    unittest.main()
