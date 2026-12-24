"""Report charts stay small and count every genome; Browse and old links use the current genomes."""

import types
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

import app
import report_charts as charts


class ReportChartTests(unittest.TestCase):
    def test_every_value_is_counted_once(self):
        random = np.random.default_rng(1)
        for values in (random.normal(4_800_000, 90_000, 50_000).round(), random.lognormal(4, 1.4, 20_000).round(), random.uniform(80, 100, 9_999), np.array([7.0] * 5), np.array([0.0]), np.array([99.87] * 3), np.array([0.1, 0.2, 0.3])):
            bar = charts.histogram(values, title="t", x_title="x", color="#000000").data[0]
            self.assertEqual(sum(bar.y), len(values))
            self.assertLessEqual(len(bar.y), 32)

    def test_bins_match_a_direct_count(self):
        values = np.random.default_rng(2).integers(1, 900, 5_000).astype(float)
        bar = charts.histogram(values, title="t", x_title="x", color="#000000").data[0]
        for centre, count, label in zip(bar.x, bar.y, bar.customdata):
            low, high = (float(part.replace(",", "")) for part in label.split(" to "))
            self.assertEqual(count, int(((values >= low) & (values <= high)).sum()), label)

    def test_years_are_whole_and_plain(self):
        bar = charts.histogram([2019, 2020, 2020, 2023], title="t", x_title="Collection year", color="#000000", nbins=10, year=True).data[0]
        self.assertEqual(dict(zip(bar.customdata, bar.y)), {"2019": 1, "2020": 2, "2021": 0, "2022": 0, "2023": 1})
        self.assertEqual(list(bar.x), [2019, 2020, 2021, 2022, 2023])

    def frame(self, size):
        random = np.random.default_rng(3)
        return pd.DataFrame({"Year": random.integers(1990, 2026, size), "Genome length": random.normal(4.8e6, 9e4, size).round()})

    def test_a_small_taxon_keeps_one_point_per_genome(self):
        self.assertEqual(len(charts.value_by_year(self.frame(charts.MAX_POINTS), "Genome length", title="t", color="#7b2d1d").data[0].x), charts.MAX_POINTS)

    def test_a_large_taxon_is_grouped_without_losing_genomes(self):
        frame = self.frame(200_000)
        figure = charts.value_by_year(frame, "Genome length", title="t", color="#7b2d1d")
        trace = figure.data[0]
        self.assertEqual(sum(item[1] for item in trace.customdata), 200_000)
        per_year = pd.Series([item[1] for item in trace.customdata]).groupby(list(trace.x)).sum()
        self.assertEqual(per_year.to_dict(), frame["Year"].value_counts().to_dict())
        self.assertLess(len(figure.to_json()), 400_000)


class BrowseTests(unittest.TestCase):
    COUNTS = {
        "species_name": [("Salmonella enterica", 640182), ("uncultured bacterium", 118789), ("Vibrio cholerae", 16359), ("Vibrio sp. A1", 9), ("Vibrionaceae strain", 8), ("Vibrio cyanobacterium", 7), ("Gammaproteobacteria bacterium", 33306), ("Candidatus Pelagibacter ubique", 3)],
        "genus_name": [("Salmonella", 651827), ("Vibrio", 45619), ("UBA1234", 80), ("Candidatus Pelagibacter", 700)],
    }

    def setUp(self):
        app._public_browse_taxa = None
        self.addCleanup(setattr, app, "_public_browse_taxa", None)
        self.queries = []
        test = self

        class Connection:
            def __enter__(self):
                return self

            def __exit__(self, *_error):
                return False

            def execute(self, query, _parameters):
                test.queries.append(query)
                column = next(name for name in test.COUNTS if name in query)
                return types.SimpleNamespace(fetchall=lambda: test.COUNTS[column])

        self.enterContext(patch("dataset_production_store.connect", Connection))
        self.snapshot = {"snapshot_id": "20261221T180038Z_genbank_bacteria_root", "release_state": "active"}
        self.enterContext(patch.object(app, "latest_canonical_snapshot", lambda **_options: self.snapshot))
        self.client = app.app.test_client()

    def page(self, query=""):
        response = self.client.get("/browse" + query)
        self.assertEqual(response.status_code, 200)
        return response.get_data(as_text=True)

    def test_current_counts_and_links(self):
        html = self.page()
        self.assertIn('href="/metadata-analysis/species/Salmonella%20enterica"', html)
        self.assertIn("640,182", html)
        self.assertIn("21 December 2026", html)
        self.assertNotIn("/taxa/", html)
        for hidden in ("Vibrio sp. A1", "Vibrionaceae", "Vibrio cyanobacterium", "Gammaproteobacteria bacterium", "UBA1234", ">uncultured bacterium<"):
            self.assertNotIn(hidden, html)
        self.page()
        self.assertEqual(len(self.queries), 2)

    def test_filters_sorting_and_pages(self):
        self.assertNotIn("Salmonella enterica</em>", self.page("?q=vibrio"))
        self.assertNotIn("Vibrio cholerae</em>", self.page("?rank=genus"))
        rows = [{"name": f"Bacillus {index:03}", "rank": "species", "genome_count": index} for index in range(250, 0, -1)]
        app._public_browse_taxa = (self.snapshot["snapshot_id"], rows)
        first, last = self.page("?sort=name"), self.page("?sort=name&page=3")
        self.assertIn("1 to 100 of 250", first)
        self.assertIn("sort=name&amp;page=2", first)
        self.assertIn("201 to 250 of 250", last)
        self.assertIn("201 to 250 of 250", self.page("?page=99&limit=x&sort=name"))
        self.page("?page=-4&rank=drop&sort=nothing")

    def test_a_missing_database_does_not_break_the_page(self):
        with patch("dataset_production_store.connect", side_effect=RuntimeError("away")):
            self.assertIn("not available right now", self.page())
        self.snapshot = None
        self.assertIn("not available right now", self.page())

    def test_old_links_lead_to_the_current_report(self):
        species = types.SimpleNamespace(taxon_rank="species", species_name="Salmonella enterica")
        with patch.object(app, "require_public_species", return_value=species), patch.object(app, "canonical_taxon_count", return_value=5) as count:
            for path, target in (("metadata", ""), ("metadata/temporal", "/temporal"), ("metadata/species_diversity", ""), ("metadata/download", "/explore"), ("metadata/download-bundle", "/explore")):
                response = self.client.get(f"/taxa/1/{path}")
                self.assertEqual((response.status_code, response.headers["Location"]), (302, f"/metadata-analysis/species/Salmonella%20enterica{target}"), path)
            self.assertEqual(self.client.get("/taxa/1/metadata/nonsense").status_code, 404)
            count.return_value = 0
            with patch.object(app, "render_taxon_metadata_section", return_value="old page") as old:
                self.assertEqual(self.client.get("/taxa/1/metadata").get_data(as_text=True), "old page")
                old.assert_called_once()


if __name__ == "__main__":
    unittest.main()
