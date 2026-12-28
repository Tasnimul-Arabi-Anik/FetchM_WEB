import csv
import re
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app import ensure_managed_metadata_schema
from final_labels import KNOWN_MEDIA, KNOWN_SAMPLES, MERGED, material_group
from food_material import FOOD_LABELS, food_material
from sample_material import ALL_MATERIALS, material, words
from source_category import CATEGORIES, CATEGORY_BY_LABEL
from submitted_record import submitted_details

TERMS = list(csv.DictReader((ROOT / "standardization" / "label_ontology_terms.csv").open(encoding="utf-8")))


def label(**attributes):
    return ensure_managed_metadata_schema(dict(attributes), force_standardization=True)


class Materials(unittest.TestCase):
    def test_specific_words_win(self):
        for text, expected in {
            "throat swab": "throat/oropharyngeal swab", "human feces": "feces/stool", "stool swab": "fecal swab", "acid mine drainage sediment": "sediment", "coastal bare tidal sandflat sediment": "coastal/tidal sediment",
            "composite rumen digesta": "rumen content", "sink drain": "environmental surface/swab", "Cucumis sativus rhizosphere": "rhizosphere soil", "ice core section from central arctic ocean": "ice/snow",
            "groundwater from uranium ore deposit": "groundwater", "chicken carcass swab": "carcass swab/rinse", "activated sludge from a wastewater plant": "activated sludge", "hospital sewage": "hospital wastewater",
            "endotracheal aspirate": "tracheal/bronchial aspirate", "fecal material [ENVO:00002003]": "feces/stool", "NCIT:C13234": "feces/stool", "leaf litter": "plant litter", "rumen liquor": "rumen content",
        }.items():
            self.assertEqual(expected, material(words(text), True)[0], text)

    def test_places_forms_and_diseases_are_not_materials(self):
        for text in ("Lake Zurich", "farm", "cold seep", "hospital", "pure culture", "marine metagenome", "urinary tract infection", "skin and soft tissue infection", "prosthetic joint infection", "hot springs metagenome", "coral reef"):
            self.assertEqual("", material(words(text), True)[0], text)

    def test_food_commodities(self):
        for text, expected in {
            "chicken thighs": "chicken meat", "comminuted turkey": "turkey meat", "ground beef": "beef", "peanut butter": "nut/seed butter", "romaine hearts": "lettuce", "pork chops": "pork", "chicken liver": "edible offal",
            "enoki mushrooms": "mushroom", "beef jerky": "sausage/processed meat", "raw milk cheese": "cheese", "catfish fillet": "fish", "roe deer": "game/other meat", "cow's milk": "milk", "dairy milk": "milk", "fruit fly": "", "green crab": "crab/lobster/crayfish",
        }.items():
            self.assertEqual(expected, food_material(text), text)


class LastStep(unittest.TestCase):
    def test_sample_type_and_medium(self):
        for attributes, sample, medium in (
            ({"Isolation Source": "soil"}, "soil", "soil"),
            ({"Isolation Source": "Rimov reservoir", "Environment Medium": "water sample"}, "lake/reservoir water", "lake/reservoir water"),
            ({"Isolation Source": "sediment", "Environment (Local Scale)": "mangrove"}, "coastal/tidal sediment", "coastal/tidal sediment"),
            ({"Host": "Homo sapiens", "Environment Medium": "fecal material [ENVO:00002003]"}, "feces/stool", "feces/stool"),
            ({"Host": "Homo sapiens", "Isolation Source": "blood", "Sample Type": "pure culture"}, "blood", ""),
            ({"Isolation Source": "human gut metagenome", "Environment Medium": "faeces"}, "feces/stool", "feces/stool"),
            ({"Isolation Source": "surface water", "Environment Medium": "estuarine water"}, "estuarine/brackish water", "estuarine/brackish water"),
            ({"Isolation Source": "marine sediment metagenome", "Environment Medium": "aquatic"}, "marine sediment", "marine sediment"),
            ({"Isolation Source": "ruminant gastrointestinal tract"}, "gut sample (material not stated)", ""),
            ({"Isolation Source": "marine metagenome"}, "", "marine material (type not stated)"),
            ({"Isolation Source": "Lake Zurich"}, "", ""),
        ):
            row = label(**attributes)
            self.assertEqual(sample, row["Sample_Type_SD"], attributes)
            if medium or attributes.get("Environment Medium"):
                self.assertEqual(medium, row["Environment_Medium_SD"], attributes)

    def test_chicken_alone_is_neither_animal_nor_food(self):
        for source, category in (("chicken", "Animal or animal food (not stated)"), ("milk", "Animal or animal food (not stated)"), ("lettuce", "Plant or plant food (not stated)"), ("chicken breast", "Food")):
            self.assertEqual(category, label(**{"Isolation Source": source})["Source_Category_SD"], source)

    def test_genome_type(self):
        for attributes, expected in (
            ({"sample_type": "metagenomic assembly"}, "metagenome-assembled genome"), ({"sample_type": "pure culture"}, "isolate genome"), ({"sample_type": "enrichment culture"}, "enrichment or mixed culture"), ({}, "isolate genome"),
        ):
            row = {**submitted_details({"attributes": [{"name": k, "value": v} for k, v in attributes.items()]}), "Organism Name": "Escherichia coli"}
            row.setdefault("Sample Type", attributes.get("sample_type"))
            self.assertEqual(expected, label(**row)["Genome_Type_SD"], attributes)
        single = {"Sample Type": "single cell"}
        self.assertEqual("", label(**single, **{"Organism Name": "Escherichia coli"})["Genome_Type_SD"])
        self.assertEqual("single-cell genome", label(**single, **{"Organism Name": "Prochlorococcus sp. MED4"})["Genome_Type_SD"])

    def test_every_label_has_an_official_term(self):
        have = {(term["field"], term["label"]) for term in TERMS}
        for name in set(ALL_MATERIALS) | set(FOOD_LABELS) | KNOWN_SAMPLES | KNOWN_MEDIA:
            self.assertIn(("material", name), have)
        for column, names in MERGED.items():
            for name in names.values():
                self.assertIn((column, name), have)
        for term in TERMS:
            self.assertRegex(term["ontology_id"], r"^(ENVO|UBERON|FOODON|PO|OBI|MONDO|NCIT|GENEPIO):C?\d+$")
            self.assertIn(term["match"], {"exact", "close", "broader"})
        self.assertEqual("UBERON:0000178", label(**{"Host": "Homo sapiens", "Isolation Source": "blood"})["Sample_Type_Ontology_ID"])
        self.assertEqual(len(have), len(TERMS))

    def test_every_material_has_a_group(self):
        self.assertEqual([], [name for name in sorted(KNOWN_SAMPLES | KNOWN_MEDIA) if material_group(name) == "Other"])
        for name, group in (("blood", "Host body fluid or lesion material"), ("nasal swab", "Swab"), ("hospital wastewater", "Wastewater, sludge or waste"), ("lake/pond sediment", "Sediment"), ("beef", "Food"), ("plant leaf", "Plant, algal or fungal material")):
            self.assertEqual(group, material_group(name))

    def test_a_second_run_changes_nothing(self):
        for source in ("blood", "soil", "lake water", "groin", "metagenome", "chicken meat", "chicken", "sink drain", "farm", "throat", "UTI", "sand", "metal", "culture"):
            first = label(**{"Isolation Source": source})
            for second in (label(**first), ensure_managed_metadata_schema(dict(first))):
                self.assertEqual({k: v for k, v in first.items() if "_SD" in k or "Ontology" in k}, {k: v for k, v in second.items() if "_SD" in k or "Ontology" in k}, source)

    def test_secondary_only_restandardization_matches_full_routing(self) -> None:
        from tools.restandardize_canonical_metadata import restandardize_secondary_row

        secondary_fields = [
            "Isolation_Source_SD",
            "Isolation_Source_SD_Broad",
            "Sample_Type_SD",
            "Environment_Medium_SD",
            "Isolation_Site_SD",
            "Host_Disease_SD",
            "Host_Health_State_SD",
        ]
        for source in ["blood", "soil", "lake water", "groin", "metagenome", "chicken meat"]:
            existing = ensure_managed_metadata_schema({"Host": "", "Isolation Source": source})
            full = ensure_managed_metadata_schema(dict(existing), force_standardization=True)
            secondary = restandardize_secondary_row(existing)
            self.assertEqual(
                {field: secondary.get(field, "") for field in secondary_fields},
                {field: full.get(field, "") for field in secondary_fields},
            )


if __name__ == "__main__":
    unittest.main()
