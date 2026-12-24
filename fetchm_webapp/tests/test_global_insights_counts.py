"""Global Insights counts the same genera and source categories as the reports do."""

import csv
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import app
from global_insights.generator import generate_global_insights_snapshot

YEAR = datetime.now(timezone.utc).year
ROWS = [
    {"Organism Name": "Escherichia coli", "Taxonomy Genus": "Escherichia", "Taxonomy Species": "Escherichia coli", "Source_Category_SD": "Animal", "Isolation Source": "blood",
     "Environment (Broad Scale)": "farm", "Assembly Release Date": f"{YEAR}-01-02"},
    {"Organism Name": "Escherichia coli", "Taxonomy Genus": "Escherichia", "Taxonomy Species": "Escherichia coli", "Source_Category_SD": "Animal", "Isolation Source": "stool", "Assembly Release Date": "2015-01-02"},
    {"Organism Name": "Lachnospiraceae bacterium", "Taxonomy Genus": "", "Taxonomy Species": "Lachnospiraceae bacterium", "Source_Category_SD": "", "Assembly Release Date": "2016-01-02"},
]


class GlobalInsightsCounts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.folder = tempfile.TemporaryDirectory()
        root = Path(cls.folder.name)
        table = root / "all.csv"
        with table.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=app.CANONICAL_METADATA_CSV_COLUMNS)
            writer.writeheader()
            for number, row in enumerate(ROWS):
                writer.writerow({"Assembly Accession": f"GCA_{number}.1", **row})
        cls.summary = generate_global_insights_snapshot(
            [{"id": 0, "species_name": "Bacteria", "taxon_rank": "canonical_root", "genome_count": 3, "metadata_clean_path": str(table)}],
            root / "global_insights", app_version="test", app_commit="unit", snapshot_id="counts", canonical_root_source=True, source_snapshot_id="root",
        )

    @classmethod
    def tearDownClass(cls):
        cls.folder.cleanup()

    def test_a_family_name_is_not_counted_as_a_genus(self):
        self.assertEqual(self.summary["overview"]["genera_observed"], 1)
        self.assertEqual([(row["label"], row["count"]) for row in self.summary["taxonomic_landscape"]["top_genera"]], [("Escherichia", 2)])
        self.assertEqual(self.summary["overview"]["species_observed"], 2)

    def test_source_categories_are_those_of_the_labels(self):
        # Animal blood and stool used to be counted as human.
        self.assertEqual({row["label"]: row["count"] for row in self.summary["host_source_bias"]["host_categories"]}, {"Animal": 2, "No category": 1})

    def test_submitted_environment_is_seen(self):
        row = next(row for row in self.summary["metadata_completeness"] if row["field"] == "Environment")
        self.assertEqual(row["raw_usable"], 1)

    def test_only_the_current_year_is_incomplete(self):
        self.assertEqual({str(row["year"]): row["partial_year"] for row in self.summary["yearly_growth"]}, {"2015": False, "2016": False, str(YEAR): True})


if __name__ == "__main__":
    unittest.main()
