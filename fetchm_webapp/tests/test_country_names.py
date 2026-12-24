"""Country and region names of places that changed or that are easy to confuse."""

import unittest

import app
from lib.fetchm_runtime.metadata import ALIASES, COUNTRY_MAPPING, extract_country


class CountryNameTests(unittest.TestCase):
    def test_soviet_union(self):
        for text in ("USSR", "USSR: Leningrad", "USSR:Kherson", "Northern Asia"):
            self.assertEqual(extract_country(text), "Soviet Union", text)
        self.assertNotIn("Northern Asia", COUNTRY_MAPPING)

    def test_russia_is_in_eastern_europe_as_in_the_united_nations_list(self):
        for name in ("Russia", "Soviet Union"):
            self.assertEqual(COUNTRY_MAPPING[name], {"Continent": "Europe", "Subcontinent": "Eastern Europe"})

    def test_korea(self):
        for text in ("Korea", "Korea: Seoul", "Korea: republic of", "South Korea: Jeju"):
            self.assertEqual(extract_country(text), "South Korea", text)
        for text in ("North Korea", "North Korea: Sea of Japan"):
            self.assertEqual(extract_country(text), "North Korea", text)

    def test_georgia_the_state_and_the_country(self):
        self.assertEqual(extract_country("Georgia: Atlanta"), "United States")
        for text in ("Georgia", "Georgia: Tbilisi", "Georgia: Vani"):
            self.assertEqual(extract_country(text), "Georgia", text)

    def test_borneo(self):
        self.assertEqual(extract_country("Borneo: Sabah, Tenom"), "Malaysia")
        self.assertIsNone(extract_country("Borneo"))

    def test_each_region_has_one_spelling_and_every_alias_leads_to_a_country(self):
        regions = {item["Subcontinent"] for item in COUNTRY_MAPPING.values()}
        self.assertEqual(len(regions), len({region.lower() for region in regions}))
        self.assertEqual([alias for alias, name in ALIASES.items() if name not in COUNTRY_MAPPING], [])

    def test_a_stored_row_gets_the_new_names(self):
        row = app.harmonize_geography_metadata({"Country": "Northern Asia", "Geographic Location": "USSR: Moscow"})
        self.assertEqual((row["Country"], row["Continent"]), ("Soviet Union", "Europe"))

    def test_the_submitted_place_decides_over_a_stored_country(self):
        for place, stored, country in (("Korea: Busan", "North Korea", "South Korea"), ("Georgia: Atlanta", "Georgia", "United States"), ("Borneo: Sabah, UMS", "unknown", "Malaysia")):
            row = app.harmonize_geography_metadata({"Country": stored, "Geographic Location": stored, "Submitted Geographic Location": place})
            self.assertEqual(row["Country"], country)
        # A place that names no country leaves the stored one alone.
        self.assertEqual(app.harmonize_geography_metadata({"Country": "France", "Submitted Geographic Location": "hospital"})["Country"], "France")


if __name__ == "__main__":
    unittest.main()
