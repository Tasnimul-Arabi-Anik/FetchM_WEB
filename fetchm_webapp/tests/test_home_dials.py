"""The three dials of the home page."""
import unittest

import app


class HomeDialTests(unittest.TestCase):
    ROWS = [{"label": "uncultured bacterium", "count": 90}] + [{"label": f"Genus species{chr(97 + n)}", "count": 10 - n} for n in range(12)]
    NAMED = r"\[?[A-Z][a-z]+\]? [a-z-]+"

    def test_only_named_groups_are_counted(self):
        found = app.largest_taxa(self.ROWS, 200, self.NAMED)
        self.assertEqual(len(found["names"]), 10)
        self.assertNotIn("uncultured bacterium", found["names"])
        self.assertAlmostEqual(found["share"], 55 / 200)

    def test_no_share_without_enough_data(self):
        self.assertIsNone(app.largest_taxa(self.ROWS[:5], 200, self.NAMED))
        self.assertIsNone(app.largest_taxa(self.ROWS, 0, self.NAMED))

    def test_page_works_before_the_first_data(self):
        metrics = {"genome_total": 0, "species_total": 5, "genus_total": 2, "largest_species": None, "largest_genera": None}
        with app.app.test_request_context("/"):
            dials = app.home_dials(metrics, None)
        self.assertEqual([dial["label"] for dial in dials], ["named species", "genera"])
        self.assertTrue(all(dial["share"] is None for dial in dials))


if __name__ == "__main__":
    unittest.main()
