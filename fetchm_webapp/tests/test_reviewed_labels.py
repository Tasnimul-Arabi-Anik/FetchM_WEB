"""What the reading of every rarely used description taught (labels 7.2)."""

import csv
import unittest
from pathlib import Path

import reviewed_labels as r
from final_labels import KNOWN_SAMPLES, material_group
from source_category import CATEGORY_BY_LABEL


def read(**fields):
    names = {"source": "Isolation Source", "host": "Host", "kind": "Submitted Source Type", "site": "Isolation Site", "disease": "Host Disease", "form": "Sample Type"}
    row = {names.get(key, key): value for key, value in fields.items()}
    row["Source_Category_SD"] = CATEGORY_BY_LABEL.get(row.get("Isolation_Source_SD", ""), "")

    def put(target, column, value, method=None):
        target[column] = value
        target[f"{column}_Method"] = method

    r.review(row, put, broad=lambda label: label, group_of=material_group)
    return row


HUMAN = {"host": "Homo sapiens", "Host_SD": "Homo sapiens", "Host_TaxID": "9606", "Isolation_Source_SD": "human clinical material"}
DOG = {"host": "dog", "Host_SD": "Canis lupus familiaris", "Host_TaxID": "9615", "Host_Phylum": "Chordata", "Host_Superkingdom": "Eukaryota", "Isolation_Source_SD": "animal clinical material"}


class Samples(unittest.TestCase):
    def sample(self, source, earlier="", **fields):
        return read(source=source, Sample_Type_SD=earlier, **{**HUMAN, **fields})["Sample_Type_SD"]

    def test_a_discharge_belongs_to_its_place(self):
        for source, label in {"ear discharge": "ear specimen", "Pharyngeal exudate": "throat/oropharyngeal specimen", "vaginal secretion": "vaginal specimen", "eye secretion": "eye specimen", "drainage fluid": "body fluid/aspirate (not specified)", "wound exudate": "wound exudate/discharge"}.items():
            self.assertEqual(label, self.sample(source, "wound exudate/discharge"), source)

    def test_misspelled_and_foreign_names(self):
        for source, label in {"Bloed": "blood", "sptum": "sputum", "stolice": "feces/stool", "Weefsel": "biopsy/tissue", "cathether tip": "medical device/catheter", "ABSC/ABD": "pus/abscess material", "decubitus": "wound/lesion specimen", "Hydrothorax": "pleural fluid", "catheteruria": "urine"}.items():
            self.assertEqual(label, self.sample(source), source)
        self.assertEqual("", self.sample("implant-associated infection"))

    def test_swabs(self):
        self.assertEqual("pus/abscess material", self.sample("Buttock Abscess Swab", "swab (site not stated)"))
        self.assertEqual("rectal/perianal swab", self.sample("reactal swab", "swab (site not stated)"))
        self.assertEqual("throat/oropharyngeal swab", self.sample("Orohparyngeal swab", "swab (site not stated)"))

    def test_a_gut_is_not_its_contents(self):
        for source, label in {"human gut metagenome": "gut sample (material not stated)", "gut contents": "gut content", "colon digesta": "gut content", "Gut_contents": "gut content", "duodenal aspirate": "gut content", "gut mucosa": "intestinal tissue"}.items():
            self.assertEqual(label, self.sample(source, "gut content"), source)
        self.assertEqual("gut content", self.sample("pig gut metagenome", "gut content", **{"Environment Medium": "Digesta"}))
        self.assertEqual("cecal sample (material not stated)", self.sample("Caecum", "cecal content"))
        self.assertEqual("cecal content", self.sample("Animal-Cattle-Dairy Cow (cecal)", "cecal content"))
        self.assertEqual("cecal content", self.sample("Cecal Steer", "cecal content"))
        self.assertEqual("rumen content", self.sample("cattle rumen", "rumen content", **{"Environment Medium": "bodily fluid"}))
        self.assertEqual("rumen sample (material not stated)", self.sample("rumen", "rumen content"))
        self.assertEqual("", self.sample("Polyethylene 37C enrichment culture inoculated with mealworm gut", "gut content"))
        self.assertEqual("gastrointestinal tract", read(source="human gut", Sample_Type_SD="gut content", **HUMAN)["Isolation_Site_SD"])

    def test_several_places_or_materials(self):
        self.assertEqual("swab (several body sites)", self.sample("Swab nose/throat/perineum", "throat/oropharyngeal swab"))
        self.assertEqual("gut sample (material not stated)", self.sample("stool/rectal swab", "rectal/perianal swab"))
        self.assertEqual("saliva", self.sample("oral metagenome", "oral specimen", Environment_Medium_SD="saliva"))
        self.assertEqual("agricultural soil", self.sample("soil", "soil", **{"Isolation_Source_SD": "soil/terrestrial environment", "Environment (Local Scale)": "Agricultural Land"}))

    def test_a_room_drain_is_no_wound_drain(self):
        self.assertEqual("body fluid/aspirate (not specified)", self.sample("JP drain", "environmental surface/swab"))
        self.assertEqual("environmental surface/swab", self.sample("Room 8 Drain", "environmental surface/swab"))

    def test_feces_named_in_another_field_stay_feces(self):
        self.assertEqual("feces/stool", self.sample("human gut metagenome", "feces/stool", **{"Environment Medium": "feces"}))
        self.assertEqual("gut sample (material not stated)", self.sample("fish gut", "feces/stool"))


class Groups(unittest.TestCase):
    def group(self, source, label, **fields):
        return read(source=source, Isolation_Source_SD=label, **fields)["Isolation_Source_SD"]

    def test_places_with_animals_are_places(self):
        self.assertEqual("agricultural environment", self.group("commercial pig farm", "animal-associated material"))
        self.assertEqual("food processing environment", self.group("chicken slaughterhouse", "animal or animal food (not stated)"))
        self.assertEqual("animal-associated material", self.group("pig farm", "animal-associated material", host="pig", Host_SD="Sus scrofa", Host_TaxID="9823", Host_Phylum="Chordata", Host_Superkingdom="Eukaryota"))

    def test_the_submitter_said_animal(self):
        self.assertEqual("animal-associated material", self.group("chicken", "animal or animal food (not stated)", kind="animal"))
        self.assertEqual("animal-associated material", self.group("feces", "clinical/host-associated material", kind="animal"))
        self.assertEqual("animal or animal food (not stated)", self.group("chicken", "animal or animal food (not stated)"))

    def test_other_phrases(self):
        self.assertEqual("animal feed", self.group("raw pet food chicken", "poultry meat/product"))
        self.assertEqual("soil/terrestrial environment", self.group("wetland soil", "freshwater/inland water"))
        self.assertEqual("human clinical material", self.group("Facility A", "healthcare facility", site="Wound", disease="wound infection", Host_Disease_SD="wound infection", host="Homo sapiens", Host_SD="Homo sapiens", Host_TaxID="9606"))

    def test_a_sick_animal_stays_clinical(self):
        self.assertEqual("animal clinical material", read(source="Dog,ear", **{**DOG, "host": "Canis lupus familiaris", "Host_Health_State_SD": "diseased"})["Isolation_Source_SD"])

    def test_a_person_in_a_hospital_is_no_building(self):
        fields = {**HUMAN, "Isolation_Source_SD": "healthcare facility"}
        self.assertEqual("human material (clinical status not stated)", read(source="hospital", **fields)["Isolation_Source_SD"])
        self.assertEqual("human clinical material", read(source="hospital", Host_Disease_SD="pneumonia", disease="pneumonia", **fields)["Isolation_Source_SD"])

    def test_water_alone_is_not_called_natural(self):
        self.assertEqual("Environment type not stated", read(source="water", Isolation_Source_SD="water (type not stated)")["Source_Category_SD"])

    def test_a_vent_is_named_beside_the_sea(self):
        row = read(source="marine hydrothermal vent", Isolation_Source_SD="marine/coastal environment")
        self.assertEqual(("marine/coastal environment", "hydrothermal vent"), (row["Isolation_Source_SD"], row["Environment_Local_Scale_SD"]))

    def test_the_environment_may_name_the_patient(self):
        self.assertEqual("ankylosing spondylitis", read(source="human gut metagenome", **{"Environment (Broad Scale)": "ankylosing spondylitis patient"}, **HUMAN)["Host_Disease_SD"])
        self.assertNotIn("Host_Disease_SD", read(source="human gut", **{"Environment (Broad Scale)": "ankylosing spondylitis patient", "Environment Medium": "healthy_person"}, **HUMAN))

    def test_the_animal_of_a_meat(self):
        food = {"Source_Category_SD": "Food"}
        self.assertEqual(("Bos taurus", "9913"), r.animal_of_meat({"Isolation Source": "comminuted beef", "Sample_Type_SD": "beef", **food}))
        self.assertEqual(("Gallus gallus", "9031"), r.animal_of_meat({"Isolation Source": "chicken carcass", "Sample_Type_SD": "chicken carcass", **food}))
        self.assertEqual(("", ""), r.animal_of_meat({"Isolation Source": "ground beef and pork", "Sample_Type_SD": "beef", **food}))

    def test_meat_sold_and_surroundings(self):
        hen = {"host": "Gallus gallus", "Host_SD": "Gallus gallus", "Host_TaxID": "9031", "Host_Genus": "Gallus", "Host_Phylum": "Chordata", "Host_Superkingdom": "Eukaryota"}
        self.assertEqual("poultry meat/product", read(source="meat", Isolation_Source_SD="meat product", **hen)["Isolation_Source_SD"])
        self.assertEqual("agricultural environment", read(source="swab - pig feeder", kind="environmental", Isolation_Source_SD="animal-associated material")["Isolation_Source_SD"])
        self.assertEqual("animal-associated material", read(source="rumen fluid", Sample_Type_SD="rumen content", Isolation_Source_SD="clinical/host-associated material")["Isolation_Source_SD"])
        self.assertEqual("", read(host="Gallus gallus", Sample_Type_SD="seawater", Isolation_Source_SD="animal-associated material", **{key: value for key, value in hen.items() if key != "host"}, **{"Environment Medium": "seawater"})["Sample_Type_SD"])
        self.assertEqual("human milk", read(source="milk", Sample_Type_SD="milk", **HUMAN)["Sample_Type_SD"])

    def test_a_farm_is_no_host(self):
        self.assertTrue(r.no_host_in_words({"Isolation Source": "Poultry farm"})("context_dictionary"))
        self.assertFalse(r.no_host_in_words({"Isolation Source": "poultry feces"})("context_dictionary"))


class HealthAndSite(unittest.TestCase):
    def test_a_named_illness_means_a_diseased_host(self):
        self.assertEqual("diseased", read(source="urethra", disease="Gonorrhea", Host_Disease_SD="gonorrhea", **HUMAN)["Host_Health_State_SD"])
        self.assertNotIn("Host_Health_State_SD", read(source="rectal swab", disease="colonization with MRSA", Host_Disease_SD="staphylococcal infection", **HUMAN))
        self.assertEqual("diseased", read(source="diseased dog", **DOG)["Host_Health_State_SD"])

    def test_the_sample_names_the_body_site(self):
        self.assertEqual("gastrointestinal tract", read(source="stool", Sample_Type_SD="feces/stool", **HUMAN)["Isolation_Site_SD"])
        self.assertEqual("urogenital tract", read(source="urine", Sample_Type_SD="urine", **DOG)["Isolation_Site_SD"])
        self.assertNotIn("Isolation_Site_SD", read(source="blood", Sample_Type_SD="blood", **HUMAN))
        self.assertNotIn("Isolation_Site_SD", read(source="pus", Sample_Type_SD="pus/abscess material", **HUMAN))
        self.assertEqual("wound", read(source="pus", Sample_Type_SD="pus/abscess material", Isolation_Site_SD="wound", **HUMAN)["Isolation_Site_SD"])


class ReviewedFile(unittest.TestCase):
    def test_only_known_labels_and_each_description_once(self):
        with (Path(r.__file__).parent / "standardization" / "reviewed_descriptions.csv").open(encoding="utf-8", newline="") as handle:
            lines = list(csv.DictReader(handle))
        self.assertGreater(len(lines), 4000)
        self.assertEqual(len(lines), len({line["description"] for line in lines}))
        for line in lines:
            self.assertIn(line["isolation_source"], {"", *CATEGORY_BY_LABEL}, line)
            self.assertIn(line["sample_type"], {"", "none", *KNOWN_SAMPLES}, line)
            self.assertIn(line["host"], {"", "none"}, line)
            self.assertTrue(line["isolation_source"] or line["sample_type"] or line["host"], line)

    def test_numbers_do_not_matter(self):
        self.assertEqual("source: ventilator_p#_bu#", r.description({"Isolation Source": "Ventilator_P21_BU22", "Host": "missing"}))


if __name__ == "__main__":
    unittest.main()
