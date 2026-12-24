"""Reviewed Isolation Source values and the clinical / host-associated split."""

import unittest

import app
from source_category import CATEGORY_BY_LABEL
from source_category import ANIMAL, ANIMAL_CLINICAL, HUMAN_CLINICAL, HUMAN_NOT_STATED
from source_review import COMBINED, review_unrecognised, reviewed_values, split_clinical


def standardize(host="", **fields):
    row = {column: "" for column in app.SPECIES_TSV_COLUMNS}
    row.update({key.replace("_", " "): value for key, value in fields.items()})
    standardized_host = {column: "" for column in app.HOST_STANDARDIZATION_COLUMNS}
    standardized_host["Host_SD"] = host
    row.update(standardized_host)
    row.update(app.standardize_secondary_metadata(row, standardized_host))
    return app.apply_managed_semantic_completion(row)


class ReviewedValueTests(unittest.TestCase):
    def test_reviewed_text_is_mapped(self):
        for raw, column, expected in (
            ("feaces", "Sample_Type_SD", "feces/stool"),
            ("liquor", "Sample_Type_SD", "cerebrospinal fluid"),
            ("hemoculture", "Sample_Type_SD", "blood"),
            ("Mov Reservoir", "Environment_Broad_Scale_SD", "freshwater environment"),
            ("powdered infant formula", "Isolation_Source_SD", "food/food product"),
            ("bed rails", "Isolation_Source_SD", "healthcare-associated environment"),
        ):
            with self.subTest(raw=raw):
                self.assertEqual(standardize(Isolation_Source=raw)[column], expected)

    def test_unknown_text_is_blank_and_flagged(self):
        result = standardize(Isolation_Source="zzqx 17")
        self.assertEqual(result["Isolation_Source_SD"], "")
        self.assertEqual(result["Isolation_Source_SD_Method"], "needs_review")
        self.assertEqual(review_unrecognised("Kathmandu"), ({}, "reviewed_not_a_source"))

    def test_ambiguous_produce_is_not_called_food(self):
        self.assertEqual(standardize("Actinidia", Isolation_Source="kiwifruit")["Isolation_Source_SD"], "")

    def test_stomach_is_tissue_and_its_contents_are_not(self):
        for raw, expected in (("stomach", "gastric tissue"), ("gastric mucosa", "gastric tissue"), ("stomach contents", "gut content"),
                              ("Gastric biopsy", "gastric biopsy"), ("cecum", "gut content")):
            with self.subTest(raw=raw):
                self.assertEqual(standardize("Homo sapiens", Isolation_Source=raw)["Sample_Type_SD"], expected)

    def test_second_review_corrections(self):
        for raw, expected in (("kelp gull", ""), ("subcutaneous reservoir", COMBINED), ("Mov Reservoir", "freshwater/inland water"),
                              ("organic kelp meal", "food/food product")):
            self.assertEqual(standardize(Isolation_Source=raw)["Isolation_Source_SD"], expected)

    def test_blank_sources_with_informative_text_are_filled(self):
        for host, raw, expected in (
            ("", "marine metagenome", "marine/coastal environment"),
            ("Homo sapiens", "human gut metagenome", HUMAN_NOT_STATED),
            ("Mus musculus", "mouse gut metagenome", ANIMAL),
            ("Homo sapiens", "pathogen.cl", HUMAN_CLINICAL),
            ("", "pathogen.cl", ""),
            ("", "Chicken Wings", "poultry meat/product"),
            ("Bos taurus", "cattle fecal samples", ANIMAL),
            ("Sus scrofa", "Animal-Swine-Market Swine", ANIMAL),
            ("Homo sapiens", "human", ""),
            ("", "chicken", ""),
            ("", "metagenome", ""),
            ("", "missing", ""),
        ):
            with self.subTest(raw=raw):
                self.assertEqual(standardize(host, **{"Isolation_Source": raw})["Isolation_Source_SD"], expected)

    def test_growing_an_isolate_does_not_make_it_clinical(self):
        for raw in ("culture", "missing", "bacterial isolate"):
            with self.subTest(raw=raw):
                self.assertNotEqual(standardize(Isolation_Source=raw, Sample_Type="cell culture")["Isolation_Source_SD"], COMBINED)
        self.assertEqual(standardize(Isolation_Source="blood", Sample_Type="cell culture")["Isolation_Source_SD"], COMBINED)
        self.assertEqual(standardize(Isolation_Source="G_DNA_Tongue dorsum")["Isolation_Source_SD"], HUMAN_NOT_STATED)

    def test_only_exact_values_match(self):
        self.assertEqual(review_unrecognised("metal")[1], "reviewed_not_a_source")
        self.assertEqual(review_unrecognised("metal hip implant site")[1], "needs_review")

    def test_semantic_rules_still_see_the_submitted_text(self):
        result = standardize(Isolation_Source="Saanich Inlet, British Columbia, Canada")
        self.assertEqual(result["Isolation_Source_SD"], "marine/coastal environment")
        self.assertEqual(result["Environment_Medium_SD"], "water")

    def test_specimen_is_not_left_as_the_source(self):
        result = standardize("Homo sapiens", Isolation_Site="Stool")
        self.assertEqual((result["Isolation_Source_SD"], result["Sample_Type_SD"]), (HUMAN_NOT_STATED, "feces/stool"))

    def test_cf_in_a_species_name_is_not_a_disease(self):
        self.assertEqual(standardize(Isolation_Source="Sponge: Neoschrammeniella cf bowerbankii")["Host_Disease_SD"], "")
        self.assertEqual(standardize(Isolation_Source="CF sputum")["Host_Disease_SD"], "cystic fibrosis")

    def test_submitted_fields_are_not_overwritten(self):
        result = standardize(Isolation_Source="liquor", Sample_Type="blood")
        self.assertEqual(result["Sample_Type_SD"], "blood")

    def test_every_label_is_a_known_category(self):
        known = {"animal feed", "food processing environment"}
        for dictionary in (app.source_standardization_synonyms(), app.SAMPLE_TYPE_SYNONYMS, app.ENVIRONMENT_MEDIUM_SYNONYMS,
                           app.ENVIRONMENT_BROAD_SYNONYMS, app.ISOLATION_SITE_SYNONYMS, app.ANATOMICAL_SITE_SYNONYMS,
                           app.ISOLATION_SOURCE_CONTEXT_OVERRIDES, app.STANDARDIZATION_BROAD_CATEGORIES):
            known |= {str(value) for value in dictionary.values()} | {str(key) for key in dictionary}
        known |= set(app.FOOD_CONTEXT_SOURCE_TERMS)
        known |= set(CATEGORY_BY_LABEL)
        for key, rule in reviewed_values().items():
            for column in ("Isolation_Source_SD", "Sample_Type_SD", "Isolation_Site_SD", "Environment_Medium_SD", "Environment_Broad_Scale_SD"):
                if rule[column]:
                    self.assertIn(rule[column], known, (key, column))


class ClinicalSplitTests(unittest.TestCase):
    def test_animal_samples_need_evidence(self):
        for host, raw, expected in (
            ("Ovis aries", "high altitude fresh fecal sample", ANIMAL),
            ("Macropodidae", "Faecal sample from Red kangaroo, Osphranter rufus", ANIMAL),
            ("Canis lupus familiaris", "infected wound", ANIMAL_CLINICAL),
            ("Bos taurus", "skin lesion swab", ANIMAL_CLINICAL),
            ("Canis lupus familiaris", "nasal cavity of a clinically healthy dog", ANIMAL),
            ("Homo sapiens", "stool", HUMAN_NOT_STATED),
            ("", "stool", COMBINED),
        ):
            with self.subTest(host=host, raw=raw):
                self.assertEqual(standardize(host, Isolation_Source=raw)["Isolation_Source_SD"], expected)

    def test_unlisted_disease_names_still_count(self):
        for disease, expected in (("Fowl Cholera", ANIMAL_CLINICAL), ("land animals:meat:pork", ANIMAL), ("Healthy", ANIMAL)):
            self.assertEqual(standardize("Gallus gallus", Isolation_Source="cloacal swab", Host_Disease=disease)["Isolation_Source_SD"], expected)

    def test_plant_hosts_are_plant_associated(self):
        self.assertEqual(split_clinical(COMBINED, host="Oryza sativa", phylum="Streptophyta", disease="", health="", sample_type="", evidence=["rice leaves"]), "plant-associated material")

    def test_disease_field_and_negation(self):
        self.assertEqual(standardize("Sus scrofa", Isolation_Source="rectal swab", Host_Disease="diarrhea")["Isolation_Source_SD"], ANIMAL_CLINICAL)
        self.assertEqual(standardize("Sus scrofa", Isolation_Source="rectal swab of non-diseased pig")["Isolation_Source_SD"], ANIMAL)


if __name__ == "__main__":
    unittest.main()
