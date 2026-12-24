"""Regression cases for the effective controlled-category keys in the December audit."""

import csv
import io
import sqlite3
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import app
from controlled_lookup import category_key, checked_categories, rule_groups
from global_insights import generator
from tools import audit_controlled_categories as audit
from tools import check_deployment_readiness_gate as gate
from tools import qa_source_sample_environment_standardization as qa


class ControlledLookupTests(unittest.TestCase):
    def test_generic_and_qualified_lookups(self):
        medium = app.ENVIRONMENT_MEDIUM_SYNONYMS
        sample = app.SAMPLE_TYPE_SYNONYMS
        source = app.ISOLATION_SOURCE_SYNONYMS
        cases = [
            (medium, "water", "water", "water (slaughter house)", "agricultural/food-production water"),
            (medium, "wastewater", "wastewater", "Wastewater (Sewage)", "sewage"),
            (medium, "environment", "environmental sample", "Environment (waste water)", "wastewater"),
            (medium, "environmental", "environmental sample", "Environmental (Air)", "air"),
            (medium, "enviroment", "environmental material", "enviroment (soil)", "soil"),
            (sample, "swab", "swab", "swab (carrier)", "surveillance swab"),
            (sample, "skin swab", "skin swab", "skin swab (Canis lupus familiaris)", "wound/skin/pus swab"),
            (sample, "fecal swab", "fecal/stool swab", "fecal swab (Porcine)", "feces/stool"),
            (sample, "screening swab", "surveillance swab", "screening swab (throat)", "oropharyngeal/throat swab"),
            (sample, "wound swab", "wound swab", "wound swab (site unspecified)", "wound/skin/pus swab"),
            (sample, "meat", "meat", "Meat (Mutton)", "meat product"),
            (sample, "other", "metadata descriptor/non-source", "Other (throat swab)", "oropharyngeal/throat swab"),
            (sample, "bacterial cell culture", "bacterial culture", "bacterial cell culture (ENVO:01001969)", "cell culture"),
            (source, "food", "food/food product", "food (meat)", "meat product"),
            (source, "food isolate", "food/food product", "food isolate (Ground beef)", "beef/meat product"),
            (source, "food products", "food/food product", "Food products (fish)", "seafood/aquatic food product"),
            (source, "meat", "meat product", "Meat (Pork)", "pork/meat product"),
        ]
        for mapping, generic, expected, specific, qualified in cases:
            with self.subTest(value=specific):
                self.assertEqual(app.standardize_metadata_concept(generic, mapping)[0], expected)
                self.assertEqual(app.standardize_metadata_concept(specific, mapping)[:2], (qualified, "dictionary"))

    def test_punctuation_and_host_normalization_are_separate(self):
        self.assertEqual(category_key("water (Dead-end ultrafiltration (DEUF))"), "water dead end ultrafiltration deuf")
        self.assertEqual(app.normalize_standardization_lookup("human (adult)"), "human")
        self.assertEqual(app.standardize_host_metadata("Air Sac")["Host_SD"], "")
        for suffix in ("[ENVO:03000033]", "(ENVO:03000033)"):
            self.assertEqual(app.standardize_metadata_concept(
                "Marine sediment " + suffix, app.ENVIRONMENT_MEDIUM_SYNONYMS
            )[:2], ("marine sediment", "dictionary"))

    def test_no_air_context_leak(self):
        for raw in ("Air Sac", "air sac franklin's gull", "bovine air", "air-dried beef", "avian air sac swab"):
            with self.subTest(raw=raw):
                row = {"Isolation Source": raw}
                result = app.standardize_secondary_metadata(row, {})
                self.assertEqual(row, {"Isolation Source": raw})
                self.assertNotIn("air", result["Environment_Medium_SD"])
                self.assertNotIn("air", result["Environment_Broad_Scale_SD"])
                self.assertNotEqual(result["Isolation_Source_SD"], "air")
        self.assertEqual(result["Sample_Type_SD"], "swab")
        surface = app.standardize_secondary_metadata({
            "Isolation Source": "environmental surface swab from air conditioner in the laboratory",
            "Environment Medium": "surface material", "Environment (Broad Scale)": "built environment",
        }, {})
        self.assertNotEqual(surface["Environment_Medium_SD"], "air")
        self.assertNotEqual(surface["Isolation_Source_SD"], "clinical/host-associated material")
        self.assertEqual(app.standardize_secondary_metadata({
            "Isolation Source": "Entryway Floor", "Environment (Broad Scale)": "environmental",
        }, {})["Isolation_Source_SD"], "environmental material")
        self.assertEqual(app.standardize_secondary_metadata({
            "Isolation Source": "rock", "Environment Medium": "stream", "Environment (Broad Scale)": "Small river biome",
        }, {})["Isolation_Source_SD"], "rock")
        for raw in ("Air", "air sample", "Environmental (Air)"):
            self.assertEqual(app.standardize_secondary_metadata({"Isolation Source": raw}, {})["Environment_Medium_SD"], "air")

    def test_context_preserves_independent_evidence(self):
        for raw, medium in (("environmental", "air"), ("water", "freshwater"), ("environment", "wastewater")):
            row = {"Isolation Source": raw, "Environment Medium": medium}
            self.assertEqual(app.standardize_secondary_metadata(row, {})["Environment_Medium_SD"], medium)
        for raw in ("environmental swab", "environmental swab sponge", "farm environmental swab", "environmental drag swab"):
            result = app.standardize_secondary_metadata({"Isolation Source": raw}, {})
            self.assertEqual(result["Isolation_Source_SD"], "environmental material")
            self.assertNotEqual(result["Environment_Medium_SD"], "air")
        result = app.standardize_secondary_metadata({"Isolation Source": "Environmental (Air)", "Environment (Broad Scale)": "environment"}, {})
        self.assertEqual(result["Environment_Medium_SD"], "air")
        result = app.standardize_secondary_metadata({"Host Disease": "Bacterial wilt of tobacco"}, {})
        self.assertEqual(result["Isolation_Source_SD"], "")
        self.assertEqual(result["Sample_Type_SD"], "")
        for value, expected in [
            ("intensive care unit and environment", "healthcare-associated environment"),
            ("food processing environment", "food processing environment"),
            ("food isolate", "food/food product"),
        ]:
            self.assertEqual(app.standardize_secondary_metadata({"Isolation Source": value}, {})["Isolation_Source_SD"], expected)

    def test_file_order_and_aliases(self):
        rows = app.load_standardization_csv(app.STANDARDIZATION_DIR / "controlled_categories.csv")
        self.assertEqual(list(checked_categories(rows).items()), list(checked_categories(reversed(rows)).items()))
        evidence = rule_groups(rows)["Environment_Medium_SD", "marine sediment envo 03000033"]
        self.assertEqual(len(evidence), 2)
        self.assertFalse(qa.audit_controlled_rules()[1]["conflict_keys"])

    def test_same_conflict_rejected_across_loader_and_checks(self):
        rows = [
            dict(source_column="Isolation Source", synonym="water (lake)", normalized_value="water",
                 destination="Environment_Medium_SD", category="lake water", status="approved"),
            dict(source_column="Environment Medium", synonym="WATER [Lake]", normalized_value="water lake",
                 destination="Environment_Medium_SD", category="soil", status="active"),
        ]
        with self.assertRaisesRegex(ValueError, "water lake"):
            checked_categories(rows)
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "rules.csv"
            with path.open("w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=rows[0])
                writer.writeheader()
                writer.writerows(rows)
            with patch.object(qa, "CONTROLLED_CATEGORIES", path), patch.object(gate, "CONTROLLED_CATEGORIES", path):
                self.assertEqual(qa.audit_controlled_rules()[1]["conflict_keys"], 1)
                self.assertEqual(gate.controlled_category_audit(Path(tmp))["conflict_keys"], 1)
            with patch("sys.argv", ["audit", "--rules", str(path), "--output-dir", tmp]), redirect_stdout(io.StringIO()):
                with self.assertRaises(SystemExit):
                    audit.main()
                self.assertIn("water lake", (Path(tmp) / "conflicting_approved_rules.csv").read_text())

    def test_admin_rules_cannot_silently_overwrite_another_source(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.row_factory = sqlite3.Row
        db.execute("CREATE TABLE standardization_rules (status,original_value,normalized_value,destination,proposed_value)")
        db.executemany("INSERT INTO standardization_rules VALUES ('approved',?,?,'Environment_Medium_SD',?)",
                       [("Test (qualifier)", "test", "water"), ("test qualifier", "test qualifier", "soil")])
        with self.assertRaisesRegex(ValueError, "test qualifier"):
            app.load_approved_standardization_rules_into_memory(db)
        self.assertNotIn("test qualifier", app.ENVIRONMENT_MEDIUM_SYNONYMS)

    def test_admin_rejects_conflict_before_persistence(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.execute("CREATE TABLE standardization_rules (status,original_value,normalized_value,destination,proposed_value,source_column)")
        db.execute("INSERT INTO standardization_rules VALUES ('approved','X (Lake)','x','Environment_Medium_SD','water','Sample Type')")
        with patch.object(app, "get_db", return_value=db):
            for source, raw in [("Host", "X [Lake]"), ("Sample Type", "X")]:
                with self.assertRaises(ValueError):
                    app.save_approved_standardization_rule(
                        source_column=source, original_value=raw, category="medium",
                        destination="Environment_Medium_SD", proposed_value="soil",
                        ontology_id="", method="manual", confidence="high", note="", approved_by="test",
                    )
        self.assertEqual(db.execute("SELECT proposed_value FROM standardization_rules").fetchall(), [("water",)])

    def test_version_salts_reuse_and_manifest(self):
        raw = {"Isolation Source": "water"}
        initial = app.metadata_standardization_input_fingerprint(raw)
        version = generator.standardization_rule_manifest()["version"]
        with patch.object(app, "LOOKUP_POLICY", "fixture"), patch.object(generator, "LOOKUP_POLICY", "fixture"):
            self.assertNotEqual(initial, app.metadata_standardization_input_fingerprint(raw))
            self.assertNotEqual(version, generator.standardization_rule_manifest()["version"])
