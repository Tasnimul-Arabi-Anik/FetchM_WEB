"""The country or sea of a genome whose record gives only coordinates."""

import unittest

import app
from lib.fetchm_runtime.metadata import COUNTRY_MAPPING
from place_from_coordinates import _shapes, place_from_coordinates, read_coordinates


class PlaceFromCoordinatesTests(unittest.TestCase):
    def test_ways_of_writing(self):
        for text, expected in {
            "23.81 N 90.41 E": (23.81, 90.41), "31.07 -64.17": (31.07, -64.17), "-27.47 DD 153.03 DD": (-27.47, 153.03),
            "N28.8 E112.2": (28.8, 112.2), "33.8688° S 151.2093° E": (-33.8688, 151.2093), "9.0820\ufffd N, 8.6753\ufffd E": (9.082, 8.6753),
            "40.7608 N 111.8910 W": (40.7608, -111.891), "24 N 90 E": (24.0, 90.0),
        }.items():
            self.assertEqual(read_coordinates(text), expected, text)

    def test_unclear_text_gives_nothing(self):
        for text in (None, "", "missing", "0.00000000 0.00000000", "245294.59 1633620.18", "99999 99999", "33 73", "40.1 N 116.3", "95.0 10.0",
                     "10.0 200.5", "23.81", "12.5-45.3", "41,345101 2,10474", "Dhaka 23.81 N 90.41 E"):
            self.assertEqual(place_from_coordinates(text), "", text)

    def test_land_coast_and_sea(self):
        for text, place in {
            "23.81 N 90.41 E": "Bangladesh", "52.52437 N 13.41053 E": "Germany", "-29.6 28.2": "Lesotho", "43.94 12.46": "San Marino",
            "38.9 -77.0": "United States", "50.08 14.43": "Czech Republic", "-6.8 39.27": "Tanzania", "22.32 114.17": "Hong Kong",
            "42.487 3.169": "France", "31.07 -64.17": "Atlantic Ocean", "57.7 19.8": "Baltic Sea", "56.5 3.2": "North Sea",
            "-9.0063 -139.1394": "Pacific Ocean", "-78.0 -170.0": "Southern Ocean", "15.0 65.0": "Indian Ocean", "35.0 18.0": "Mediterranean Sea",
        }.items():
            self.assertEqual(place_from_coordinates(text), place, text)

    def test_disputed_and_unnamed_areas_stay_empty(self):
        for text in ("45.05 34.10", "35.4 77.1", "42.0 51.0"):  # Crimea, Siachen Glacier, Caspian Sea
            self.assertEqual(place_from_coordinates(text), "", text)

    def test_every_name_is_one_the_site_uses(self):
        self.assertEqual({str(name) for name in _shapes().names if name} - set(COUNTRY_MAPPING), set())


class CountryOfARecordTests(unittest.TestCase):
    def read(self, **row):
        return app.harmonize_geography_metadata({key.replace("_", " "): value for key, value in row.items()})

    def test_coordinates_fill_an_empty_place(self):
        row = self.read(Submitted_Latitude_Longitude="23.81 N 90.41 E")
        self.assertEqual((row["Country"], row["Continent"], row["Subcontinent"]), ("Bangladesh", "Asia", "Southern Asia"))
        self.assertEqual((row["Country_Source"], row["Geo_Recovery_Status"]), ("Submitted Latitude Longitude", "from_coordinates"))
        self.assertEqual(app.harmonize_geography_metadata(row), row)

    def test_a_named_place_is_never_overruled(self):
        row = self.read(Submitted_Geographic_Location="China: Beijing", Geographic_Location="China: Beijing", Submitted_Latitude_Longitude="55.7 N 12.5 E")
        self.assertEqual((row["Country"], row["Country_Source"]), ("China", "Country"))

    def test_the_field_a_country_came_from_is_kept(self):
        row = self.read(Isolation_Source="river water in Bangladesh")
        self.assertEqual((row["Country"], row["Country_Source"]), ("Bangladesh", "Isolation Source"))
        self.assertEqual(app.harmonize_geography_metadata(row), row)

    def test_a_corrected_record_replaces_the_country_read_from_coordinates(self):
        row = self.read(Submitted_Latitude_Longitude="23.81 N 90.41 E")
        row["Submitted Latitude Longitude"] = "52.52 N 13.41 E"
        self.assertEqual(app.harmonize_geography_metadata(row)["Country"], "Germany")
        row["Submitted Latitude Longitude"] = None
        self.assertEqual(app.harmonize_geography_metadata(row)["Country"], "absent")


if __name__ == "__main__":
    unittest.main()
