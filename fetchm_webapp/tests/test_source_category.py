"""Two-level isolation source: labels, categories and the evidence rules."""

import csv
import tempfile
import types
import unittest
from pathlib import Path

import app
import source_category as sc


def standardize(host="", phylum="", **fields):
    row = {column: "" for column in app.SPECIES_TSV_COLUMNS}
    row.update({key.replace("_", " "): value for key, value in fields.items()})
    hosts = {column: "" for column in app.HOST_STANDARDIZATION_COLUMNS}
    hosts.update({"Host_SD": host, "Host_Phylum": phylum})
    row.update(hosts)
    row.update(app.standardize_secondary_metadata(row, hosts))
    return app.apply_managed_semantic_completion(row)


HUMAN = {"host": "Homo sapiens", "phylum": "Chordata"}
COW = {"host": "Bos taurus", "phylum": "Chordata"}


class SourceCategoryTests(unittest.TestCase):
    def check(self, cases):
        for kwargs, label, category in cases:
            with self.subTest(**kwargs):
                result = standardize(**kwargs)
                self.assertEqual((result["Isolation_Source_SD"], result["Source_Category_SD"]), (label, category))

    def test_every_label_has_one_category(self):
        labels = [label for group in sc._GROUPS.values() for label in group]
        self.assertEqual(len(labels), len(set(labels)))
        self.assertEqual(len(sc.CATEGORIES), 14)
        for target in sc._MERGE.values():
            self.assertTrue(target in sc.CATEGORY_BY_LABEL or target == "host-associated material", target)

    def test_human_material_needs_evidence_to_be_clinical_or_not(self):
        self.check([
            ({**HUMAN, "Isolation_Source": "blood"}, sc.HUMAN_CLINICAL, "Human"),
            ({**HUMAN, "Isolation_Source": "sterile site"}, sc.HUMAN_CLINICAL, "Human"),
            ({**HUMAN, "Isolation_Source": "stool", "Host_Disease": "diarrhea"}, sc.HUMAN_CLINICAL, "Human"),
            ({**HUMAN, "Isolation_Source": "pathogen.cl"}, sc.HUMAN_CLINICAL, "Human"),
            ({**HUMAN, "Isolation_Source": "stool"}, sc.HUMAN_NOT_STATED, "Human"),
            ({**HUMAN, "Isolation_Source": "human gut metagenome"}, sc.HUMAN_NOT_STATED, "Human"),
            ({**HUMAN, "Isolation_Source": "feces from healthy adult"}, sc.HUMAN_NON_CLINICAL, "Human"),
            ({**HUMAN, "Isolation_Source": "rectal swab", "Host_Disease": "colonization"}, sc.HUMAN_NON_CLINICAL, "Human"),
        ])

    def test_other_hosts(self):
        self.check([
            ({**COW, "Isolation_Source": "feces"}, sc.ANIMAL, "Animal"),
            ({**COW, "Isolation_Source": "liver abscess"}, sc.ANIMAL_CLINICAL, "Animal"),
            ({"host": "Zea mays", "phylum": "Streptophyta", "Isolation_Source": "root"}, sc.PLANT, "Plant"),
            ({"Isolation_Source": "lichen metagenome"}, sc.OTHER_HOST, "Other host (alga, fungus, protist)"),
            ({"Isolation_Source": "feces"}, sc.COMBINED, "Host type not stated"),
            ({"Isolation_Source": "feces", "Environment_Medium": "mouse gut"}, sc.ANIMAL, "Animal"),
            ({"Isolation_Source": "feces", "Host": "human or animal"}, sc.COMBINED, "Host type not stated"),
        ])

    def test_environment_is_split_by_setting(self):
        self.check([
            ({"Isolation_Source": "marine metagenome"}, sc.MARINE, "Natural environment"),
            ({"Isolation_Source": "lake water"}, sc.FRESH, "Natural environment"),
            ({"Isolation_Source": "soil"}, sc.SOIL, "Natural environment"),
            ({"Isolation_Source": "hot spring sediment"}, sc.GEOLOGIC, "Natural environment"),
            ({"Isolation_Source": "deep-sea hydrothermal deposit"}, sc.MARINE, "Natural environment"),
            ({"Isolation_Source": "groundwater"}, sc.GROUND, "Natural environment"),
            ({"Isolation_Source": "water"}, sc.WATER, "Natural environment"),
            ({"Isolation_Source": "activated sludge"}, sc.WASTE, "Wastewater and engineered"),
            ({"Isolation_Source": "environmental swab"}, sc.ENVIRONMENT, "Environment type not stated"),
        ])

    def test_a_sample_type_that_names_a_food_or_place_is_not_host_material(self):
        self.check([
            ({"Isolation_Source": "ice cream"}, "dairy food", "Food"),
            ({"Isolation_Source": "smoked salmon"}, "seafood/aquatic food product", "Food"),
            ({"Isolation_Source": "stream"}, sc.FRESH, "Natural environment"),
            ({"Isolation_Source": "sink"}, sc.BUILT, "Wastewater and engineered"),
            ({"Isolation_Source": "surface soil near the sewage outlet of the fertilizer plant"}, sc.SOIL, "Natural environment"),
        ])

    def test_an_animal_name_does_not_make_it_meat(self):
        self.check([
            ({"host": "Gallus gallus", "phylum": "Chordata", "Isolation_Source": "chicken gut metagenome"}, sc.ANIMAL, "Animal"),
            ({"host": "Gallus gallus", "phylum": "Chordata", "Isolation_Source": "chicken breast"}, "poultry meat/product", "Food"),
            ({"Isolation_Source": "swine carcass swab"}, "pork/meat product", "Food"),
            ({"Isolation_Source": "broiler carcass swab"}, "poultry meat/product", "Food"),
            ({"Isolation_Source": "carcass swab"}, "meat product", "Food"),
            ({**COW, "Isolation_Source": "bovine carcass"}, "beef/meat product", "Food"),
            ({"host": "Ovis aries", "phylum": "Chordata", "Isolation_Source": "carcass"}, "meat product", "Food"),
            ({"host": "Gallus gallus", "phylum": "Chordata", "Isolation_Source": "chicken carcass"}, "poultry meat/product", "Food"),
            ({"host": "Procyon lotor", "phylum": "Chordata", "Isolation_Source": "feces Little River Basin raccoon"}, sc.ANIMAL, "Animal"),
            ({"Isolation_Source": "organic vegetable farm"}, sc.AGRICULTURAL, "Farm and food production"),
        ])

    def test_host_gives_the_category_when_the_source_is_blank(self):
        for kwargs, category, method in (
            ({**HUMAN, "Host": "Homo sapiens", "Isolation_Source": "missing"}, "Human", "host_only"),
            ({**COW, "Host": "Bos taurus"}, "Animal", "host_only"),
            ({}, "", "missing"),
        ):
            with self.subTest(**kwargs):
                result = standardize(**kwargs)
                self.assertEqual(result["Isolation_Source_SD"], "")
                self.assertEqual((result["Source_Category_SD"], result["Source_Category_SD_Method"]), (category, method))
        # "chicken" with no submitted host may be the bird or the meat.
        self.assertEqual(sc.source_category({"Host_SD": "Gallus gallus", "Host_Phylum": "Chordata", "Host_Genus": "Gallus", "Host_Class": "Aves", "Isolation Source": "chicken"}), ("", "animal_or_food_not_stated"))

    def test_a_person_in_hospital_and_a_hospital_sink_differ(self):
        self.check([
            ({**HUMAN, "Isolation_Source": "hospital"}, "healthcare facility", "Human"),
            ({**HUMAN, "Isolation_Source": "hospital sink"}, "healthcare-associated environment", "Healthcare environment"),
        ])

    def test_one_word_does_not_outrank_the_rest(self):
        fish = {"host": "Oncorhynchus tshawytscha", "phylum": "Chordata"}
        self.check([
            ({**HUMAN, "Isolation_Source": "rice-water stool"}, sc.HUMAN_NOT_STATED, "Human"),
            ({**HUMAN, "Isolation_Source": "ileostomy effluent evening sample"}, sc.HUMAN_NOT_STATED, "Human"),
            ({**HUMAN, "Isolation_Source": "swab from burns"}, sc.HUMAN_CLINICAL, "Human"),
            ({**HUMAN, "Isolation_Source": "soil adjacent to human cadaver hip"}, sc.SOIL, "Natural environment"),
            ({"Isolation_Source": "deep-sea ferromanganese nodule"}, sc.MARINE, "Natural environment"),
            ({"Isolation_Source": "root nodule"}, sc.PLANT, "Plant"),
            ({"Isolation_Source": "non-hospital wastewater"}, sc.WASTE, "Wastewater and engineered"),
            ({"Isolation_Source": "chicken house front"}, sc.AGRICULTURAL, "Farm and food production"),
            ({"Isolation_Source": "stool (odocoileus hemionus)"}, sc.ANIMAL, "Animal"),
            ({**fish, "Isolation_Source": "Chinook salmon", "Host_Disease": "mycobacteriosis"}, sc.ANIMAL_CLINICAL, "Animal"),
            ({**fish, "Isolation_Source": "Chinook salmon"}, "seafood/aquatic food product", "Food"),
        ])

    def test_text_and_category_do_not_contradict(self):
        sponge = {"host": "Mycale hentscheli", "phylum": "Porifera"}
        self.check([
            ({"Isolation_Source": "anaerobic dechlorinating bioreactor; consortium maintained in serum bottles"}, sc.ENGINEERED, "Wastewater and engineered"),
            ({"Isolation_Source": "meat and bone meal"}, "animal feed", "Farm and food production"),
            ({"Isolation_Source": "pork chops bone-in"}, "pork/meat product", "Food"),
            ({"Isolation_Source": "raw milk cheese"}, "dairy food", "Food"),
            ({"Isolation_Source": "red panda feces"}, sc.ANIMAL, "Animal"),
            ({"Isolation_Source": "sediment adjacent to a sperm whale carcass"}, sc.MARINE, "Natural environment"),
            ({**sponge, "Isolation_Source": "marine sponge"}, sc.ANIMAL, "Animal"),
            ({**sponge, "Isolation_Source": "coral reef seawater"}, sc.MARINE, "Natural environment"),
            ({"Isolation_Source": "feces of Pan paniscus"}, sc.ANIMAL, "Animal"),
            ({"Isolation_Source": "environmental swab - cheese manufacturer"}, sc.ENVIRONMENT, "Environment type not stated"),
        ])

    def test_the_report_shows_the_category_chart(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "metadata_clean.csv"
            rows = [{"Assembly Accession": f"GCA_{n}", "Organism Name": "Listeria monocytogenes", "Isolation_Source_SD": sc.HUMAN_CLINICAL, "Source_Category_SD": "Human"} for n in range(3)]
            with path.open("w", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
                writer.writeheader()
                writer.writerows(rows)
            species = types.SimpleNamespace(metadata_clean_path=str(path), species_name="Listeria monocytogenes", taxon_rank="species", slug="listeria", genome_count=3, id=0, metadata_last_built_at=None)
            plots = app.load_taxon_metadata_analysis(species)["plots"]
        self.assertIn("source_category_bar", plots)

    def test_a_second_run_changes_nothing(self):
        for kwargs in ({**HUMAN, "Isolation_Source": "stool"}, {**COW, "Isolation_Source": "feces"}, {"Isolation_Source": "marine metagenome"},
                       {"Isolation_Source": "cattle manure"}, {"Isolation_Source": "drinking water"}):
            with self.subTest(**kwargs):
                once = standardize(**kwargs)
                self.assertEqual(app.apply_managed_semantic_completion(dict(once)), once)


if __name__ == "__main__":
    unittest.main()
