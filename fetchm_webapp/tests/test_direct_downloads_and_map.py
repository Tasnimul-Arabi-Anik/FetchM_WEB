"""Sequences straight from NCBI, the page of all genomes and the pictures of the home page."""

import csv
import html
import json
import re
import tempfile
import unittest
from io import StringIO
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

import numpy as np

import app
import report_explore
import world_map
from test_country_analysis import BASE, COUNTRIES, DOWNLOAD, SNAPSHOT, write_fixture
from test_metadata_standardization_regressions import isolated_initialized_app_client


def write_table(path, count, note='a "note",\nwith a second line, é'):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["Assembly Accession", "Country", "Source_Category_SD", "Isolation_Source_SD", "Assembly Stats Total Sequence Length", "Collection Date", "Note"])
        for i in range(count):
            writer.writerow([f"GCA_{i:09d}.1", ["France", "Singapore", ""][i % 3], "Human" if i % 2 else "", "soil/terrestrial environment" if i % 5 == 0 else "", 1_000_000, "2020", note if i % 4 else ""])


class IndexTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def index(self, count, name="t"):
        table = self.folder / f"{name}.csv"
        write_table(table, count)
        report_explore.build(table, self.folder / name)
        return table, report_explore.load(self.folder / name)

    def test_reading_chosen_rows_by_place_equals_reading_the_whole_table(self):
        table, index = self.index(500)
        self.assertEqual(len(index.starts), 502)
        random = np.random.default_rng(1)
        for share in (0, .01, .5, 1):
            mask = random.random(500) < share
            for columns in (None, ["Country", "Note"]):
                self.assertEqual("".join(report_explore.filtered_lines(table, mask, columns, index.starts)), "".join(report_explore.filtered_lines(table, mask, columns)))

    def test_line_places_do_not_depend_on_the_block_size(self):
        table, index = self.index(40)
        for block in (1, 7, 64):
            self.assertEqual(report_explore.row_starts(table, block).tolist(), index.starts.tolist())

    def test_links_hold_every_genome_once(self):
        for count, links in ((1, 1), (100, 1), (101, 2), (1000, 10)):
            _, index = self.index(count, f"n{count}")
            answer = report_explore.direct_downloads(index, None, "Name")
            self.assertEqual(len(answer["links"]), links)
            self.assertFalse(answer["large"])
            found = [name for link in answer["links"] for name in urlparse(link["url"]).path.split("/accession/")[1].split("/")[0].split(",")]
            self.assertEqual(found, report_explore.accessions(index, None))
            self.assertTrue(all(len(link["url"]) < 2000 and link["url"].startswith("https://api.ncbi.nlm.nih.gov/") for link in answer["links"]))
            self.assertEqual(len({parse_qs(urlparse(link["url"]).query)["filename"][0] for link in answer["links"]}), links)
            self.assertAlmostEqual(answer["size"], count * 290_000, delta=count)

    def test_many_genomes_need_the_program(self):
        _, index = self.index(1001)
        answer = report_explore.direct_downloads(index, None, "Name")
        self.assertEqual((answer["large"], answer["links"]), (True, []))
        self.assertEqual(b"".join(report_explore.accession_lines(index, None)).decode().split(), report_explore.accessions(index, None))

    def test_older_folder_without_the_new_files_still_works(self):
        table, _ = self.index(9)
        for name in ("length.npy", "starts.npy"):
            (self.folder / "t" / name).unlink()
        index = report_explore.Index(self.folder / "t")
        self.assertEqual(report_explore.direct_downloads(index, None, "N")["size"], 0)
        self.assertIsNone(index.starts)

    def test_picture_counts(self):
        _, index = self.index(30)
        picture = world_map.picture(index)
        self.assertEqual(sum(area["count"] for area in picture["areas"]) + sum(point["count"] for point in picture["points"]), picture["known"])
        self.assertEqual([area["count"] for area in picture["areas"] if area["name"] == "France"], [10])
        self.assertEqual([(point["name"], point["step"]) for point in picture["points"]], [("Singapore", 2)])
        self.assertEqual([(group["name"], group["count"]) for group in picture["groups"]], [("Human", 15), ("Soil", 6)])

    def test_steps(self):
        self.assertEqual([world_map.step(count) for count in (0, 1, 9, 10, 999, 1000, 99_999, 100_000, 5_000_000)], [0, 1, 1, 2, 3, 4, 5, 6, 6])

    def test_every_outline_stays_inside_the_map(self):
        drawn = world_map.shapes()
        for key, shape in drawn["shapes"].items():
            for ring in re.findall(r"M([^z]+)z", shape["d"]):
                points = [tuple(map(float, pair.split(","))) for pair in ring.split("l")]
                places = np.cumsum(points, axis=0)
                self.assertTrue((places >= -1).all() and (places[:, 0] <= drawn["width"] + 1).all() and (places[:, 1] <= drawn["height"] + 1).all(), key)
                # A country cut by the date line must not be drawn across the whole map.
                self.assertLess(max(abs(x) for x, _ in points[1:]), 150, key)


class PageTests(unittest.TestCase):
    def setUp(self):
        self.client = self.enterContext(isolated_initialized_app_client())
        self.enterContext(patch.object(app, "latest_canonical_snapshot", return_value=SNAPSHOT))
        self.enterContext(patch.object(app, "canonical_taxon_count", return_value=len(COUNTRIES)))
        self.enterContext(patch.object(app, "write_canonical_metadata_csv", side_effect=write_fixture))
        self.enterContext(patch.dict(app.app.config, TESTING=True))

    def publish(self, key, count=30):
        table = app.CANONICAL_METADATA_REPORTS_DIR / key / "metadata_clean.csv"
        write_table(table, count)
        app.publish_all_genomes(SNAPSHOT, table)
        return table

    def test_report_offers_sequences_without_an_account(self):
        page = html.unescape(self.client.get(BASE + "/explore?f_country=Bangladesh").data.decode())
        self.assertIn("/accession/0,5/download?include_annotation_type=GENOME_FASTA", page)
        self.assertIn("Download 2 genomes (ZIP)", page)
        self.assertIn("/explore#sequences", self.client.get(BASE).data.decode())
        self.assertNotIn("Sign in to get sequences", page)

    def test_accession_list(self):
        self.client.get(BASE)
        answer = self.client.get(DOWNLOAD + "?f_country=Bangladesh&columns=accessions")
        self.assertEqual(answer.data, b"0\n5\n")
        self.assertIn("Example_species_filtered_accessions.txt", answer.headers["Content-Disposition"])

    def test_before_the_first_table_the_site_works_without_the_map(self):
        self.assertEqual(self.client.get("/explore").status_code, 302)
        self.assertEqual(self.client.get("/explore/download").status_code, 404)
        self.assertNotIn("world-map", self.client.get("/").data.decode())

    def test_all_genomes(self):
        self.publish("a" * 24)
        home = html.unescape(self.client.get("/").data.decode())
        self.assertIn('href="/explore?f_country=France#genomes"', home)
        self.assertIn('href="/explore?f_source==soil/terrestrial+environment#genomes"', home.replace("%2F", "/").replace("%3D", "=").replace("%20", "+"))
        page = self.client.get("/explore?f_country=France").data.decode()
        self.assertIn("10 of 30 genomes", page)
        with self.client.get("/explore/download?f_country=France") as answer:
            self.assertEqual([row["Country"] for row in csv.DictReader(StringIO(answer.data.decode()))], ["France"] * 10)

    def test_a_table_that_is_too_long_needs_a_filter(self):
        self.publish("a" * 24)
        with patch.object(app, "ALL_GENOMES_TABLE_LIMIT", 12):
            self.assertIn("Add a filter to download a table", self.client.get("/explore").data.decode())
            self.assertEqual(self.client.get("/explore/download?columns=standardized").status_code, 400)
            self.assertEqual(self.client.get("/explore/download?f_country=France").status_code, 200)
            self.assertEqual(len(self.client.get("/explore/download?columns=accessions").data.split()), 30)

    def test_a_new_table_replaces_only_the_earlier_one(self):
        first, other = self.publish("a" * 24), app.CANONICAL_METADATA_REPORTS_DIR / ("c" * 24)
        other.mkdir()
        self.publish("a" * 24)
        self.assertTrue(first.is_file())
        self.publish("b" * 24, 60)
        self.assertFalse(first.parent.exists())
        self.assertTrue(other.is_dir())
        self.assertIn("60 of 60 genomes", self.client.get("/explore").data.decode())

    def test_a_failed_build_keeps_the_earlier_table(self):
        self.publish("a" * 24)
        with patch.object(report_explore, "build", side_effect=OSError), self.assertRaises(OSError):
            self.publish("b" * 24)
        self.assertIn("30 of 30 genomes", self.client.get("/explore").data.decode())

    def test_a_damaged_pointer_cannot_lead_outside_the_reports(self):
        for text in ("", "[]", json.dumps({"folder": "../../etc"})):
            (app.DATA_DIR / app.ALL_GENOMES_POINTER).write_text(text)
            self.assertEqual(self.client.get("/explore").status_code, 302)


if __name__ == "__main__":
    unittest.main()
