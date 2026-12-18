import csv
import unittest
from concurrent.futures import ThreadPoolExecutor
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import app
from test_metadata_standardization_regressions import isolated_initialized_app_client


SNAPSHOT = dict(snapshot_id="fixture", rule_fingerprint="v1", release_state="active")
BASE = "/metadata-analysis/species/Example%20species"
DOWNLOAD = "/metadata-analysis-download/species/Example%20species"
COUNTRIES = ["Bangladesh", "France", "", "unknown", "not provided", "Bangladesh"]


def write_fixture(snapshot, rank, name, output):
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=app.CANONICAL_METADATA_CSV_COLUMNS)
        writer.writeheader()
        for i, country in enumerate(COUNTRIES):
            writer.writerow({
                "Country": country, "Assembly Accession": str(i), "Organism Name": "Example species",
                "Collection Date": str(2010 + i), "Host_SD": "host" + str(i),
                "Assembly Stats Total Sequence Length": str(1000 + i),
                "Assembly Level": "Complete", "Isolation Source": "example, " + str(i),
                "CheckM completeness": "95" if i == 0 else "",
            })
    return len(COUNTRIES)


class CountryAnalysisTests(unittest.TestCase):
    def setUp(self):
        self.client = self.enterContext(isolated_initialized_app_client())
        self.enterContext(patch.object(app, "latest_canonical_snapshot", return_value=SNAPSHOT))
        self.enterContext(patch.object(app, "canonical_taxon_count", return_value=len(COUNTRIES)))
        self.writer = self.enterContext(patch.object(app, "write_canonical_metadata_csv", side_effect=write_fixture))
        self.enterContext(patch.dict(app.app.config, TESTING=True))

    def test_filtered_sections_counts_and_download_are_consistent(self):
        query = "?country=Bangladesh"
        for section in app.metadata_sections_for_rank("species"):
            response = self.client.get(BASE + "/" + section + query)
            self.assertEqual(response.status_code, 200)
            self.assertIn(b"Bangladesh: 2 of 6 genomes", response.data)
            self.assertIn(b"3 missing or unknown", response.data)
            self.assertIn(b"/host?country=Bangladesh", response.data)
            self.assertIn(b"metadata-analysis-download/species/Example%20species?country=Bangladesh", response.data)
            if section == "geography":
                self.assertIn(b'data-figure="geography_map"', response.data)
        status = self.client.get("/api" + BASE + "/status" + query).get_json()
        self.assertEqual((status["status"], status["row_count"]), ("completed", 2))
        self.assertIn(query, status["metadata_url"])
        with self.client.get(DOWNLOAD + query) as download:
            self.assertIn("Bangladesh", download.headers["Content-Disposition"])
            rows = list(csv.DictReader(StringIO(download.data.decode())))
        with self.client.get(DOWNLOAD) as download:
            all_rows = list(csv.DictReader(StringIO(download.data.decode())))
        self.assertEqual(len(all_rows), 6)
        self.assertEqual(rows, [row for row in all_rows if row["Country"] == "Bangladesh"])
        key = app.canonical_report_cache_key("fixture", "v1", "species", "Example species", country="bangladesh")
        report = app.load_canonical_report_analysis(app.canonical_report_task_row(key))
        self.assertEqual(report["top_countries"], [["Bangladesh", 2]])
        self.assertEqual(report["genome_length"]["mean"], 1002.5)
        self.assertEqual(report["top_standardized_hosts"], [["host0", 1], ["host5", 1]])
        self.assertEqual(report["quality_bands"][-1]["count"], 1)
        self.assertEqual(report["fieldnames"], list(rows[0]))
        self.assertEqual(self.writer.call_count, 1)

    def test_no_matching_country_and_invalid_inputs_never_download_all(self):
        for country in ["unknown", "not%20provided", "Atlantis"]:
            response = self.client.get(BASE + "?country=" + country)
            self.assertEqual(response.status_code, 404)
            self.assertIn(b"No matching genomes", response.data)
            self.assertEqual(self.client.get(DOWNLOAD + "?country=" + country).status_code, 404)
        self.assertEqual(self.client.get(BASE + "?country=A&country=B").status_code, 400)
        self.assertEqual(self.client.get("/metadata-analysis/genus/Example?country=France").status_code, 400)
        self.assertEqual(self.client.get("/metadata-analysis/genus/Example").status_code, 200)

    def test_queued_filter_stays_separate_and_only_one_worker_claims_it(self):
        self.client.get(BASE)
        with patch.object(app, "CANONICAL_METADATA_SYNC_ROW_LIMIT", 1):
            response = self.client.get(BASE + "/quality?country=france")
            self.assertIn(b"/quality?country=France", response.data)
            self.client.get(BASE + "?country=France")
        with ThreadPoolExecutor(max_workers=4) as executor:
            claims = list(executor.map(app.claim_next_canonical_metadata_report_task, ["A", "B", "C", "D"]))
        self.assertEqual(sum(row is not None for row in claims), 1)
        task = next(row for row in claims if row)
        self.assertEqual(task["country"], "France")
        self.assertEqual(self.client.get(DOWNLOAD + "?country=France").status_code, 404)
        app.generate_canonical_metadata_report(task)
        app.finish_canonical_metadata_report_task(task["id"], "completed")
        self.assertIn(b"France: 1 of 6", self.client.get(BASE + "?country=france").data)
        self.assertIn(b"All countries: 6 of 6", self.client.get(BASE).data)

    def test_count_mismatch_rejects_partial_csv(self):
        base = Path(app.DATA_DIR) / "fixture.csv"
        write_fixture(None, None, None, base)
        dest = base.with_name("result.csv")
        with self.assertRaises(ValueError):
            app.write_country_csv(base, dest, "France", 2)
        self.assertFalse(dest.exists())
        self.assertFalse(dest.with_suffix(".tmp").exists())

    def test_failed_generation_needs_explicit_retry(self):
        self.client.get(BASE)
        url = BASE + "?country=France"
        with patch.object(app, "write_country_csv", side_effect=ValueError("fixture detail")) as write:
            with self.assertLogs(level="ERROR"):
                response = self.client.get(url)
            self.assertNotIn(b"fixture detail", response.data)
            self.assertIn(b"Retry", response.data)
            self.assertNotIn(b"window.location.replace", response.data)
            self.client.get(url)
            write.assert_called_once()
        self.assertIn(b"France: 1 of 6", self.client.get(url + "&retry=1").data)

    def test_missing_country_values_never_create_a_filter(self):
        for label in ("unknown", "null", "not provided", "N/A", "absent", "", "  "):
            self.assertEqual(app.report_country(label), "")
        self.assertEqual(app.report_country("  New Zealand "), "New Zealand")

    def test_existing_cache_identity_and_schema_survive_reinitialization(self):
        key = app.canonical_report_cache_key("fixture", "v1", "species", "Example species")
        self.assertEqual(key, "f6c64573046680c9230e5a3e")
        self.client.get(BASE)
        with app.app.app_context():
            app.init_db()
        self.client.get(BASE)
        self.writer.assert_called_once()
