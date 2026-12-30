import unittest

from app import harmonize_geography_metadata


def country(place="", coordinates="", **more):
    row = {"Submitted Geographic Location": place, "Geographic Location": place, "Submitted Latitude Longitude": coordinates, **{k.replace("_", " "): v for k, v in more.items()}}
    first = harmonize_geography_metadata(row)
    again = harmonize_geography_metadata(first)
    assert first["Country"] == again["Country"], (first["Country"], again["Country"])
    return first["Country"]


class PlaceCorrectionsTest(unittest.TestCase):
    def test_regions_with_an_entry_of_their_own(self):
        for place, expected in {
            "China: Hong Kong SAR": "Hong Kong", "China:Macao": "Macau", "China: Taiwan": "Taiwan", "USA: Puerto Rico": "Puerto Rico", "Norway: Kongsfjorden, Svalbard": "Svalbard",
            "France: Reunion island": "Reunion", "Denmark: South Greenland, Kap Hegh": "Greenland", "Micronesia: Saipan": "Northern Mariana Islands",
            "China: Shenzhen": "China", "USA: New Jersey": "United States", "USA: South Georgia": "United States", "USA: Virgin Islands ex Haiti": "United States",
            "Kuwait: Al-Gazali": "Kuwait", "Atlantic Ocean:Mid Cayman Rise": "Atlantic Ocean", "United Kingdom: Faroe Shetland Channel": "United Kingdom", "USA: Dublin, Ohio": "United States",
        }.items():
            self.assertEqual(expected, country(place), place)

    def test_coordinates_give_way_to_the_country_on_land(self):
        self.assertEqual("China", country("China", "55.676098 12.568337", Isolation_Source="human gut metagenome"))
        self.assertEqual("Netherlands", country("Netherlands", "42.7339 25.4858"))
        self.assertEqual("Tanzania", country("Tanzania", "6.68 N 36.01 W"))

    def test_the_sea_and_lakes(self):
        self.assertEqual("Pacific Ocean", country("Costa Rica", "0.8736 -97.0511", Isolation_Source="surface seawater"))
        self.assertEqual("Costa Rica", country("Costa Rica", "9.5 -84.9", Isolation_Source="surface seawater"))
        self.assertEqual("Austria", country("Austria", "45.575359 13.659588", BioSample_Description="PELAGICS-MAG-vs-bin046036: from Hallst\u00e4tter See lake"))
        self.assertEqual("Switzerland", country("Austria", "47.350545 8.677677", BioSample_Description="Bacteroidetes assembled from Lake Greifensee"))
        self.assertEqual("South Korea", country("South Korea: Jeju Seongsan", "33.46 N 26.93 E", Isolation_Source="debris floating on the surface of the seawater"))
        self.assertEqual("Australia", country("Portugal: Aveiro | Universidade de Aveiro", "-23.44 151.91", Host="Halluxium pauxillum"))
        self.assertEqual("French Guiana", country("French Guiana: Petit Saut", "12.071383 N 53.039049 W", Isolation_Source="termite gut"))

    def test_words_of_the_record(self):
        self.assertEqual("South Africa", country("Stanger Hospital", BioSample_Title="Sample from Mycobacterium tuberculosis TKK_04_0131"))
        self.assertEqual("Brunei", country("Borneo: Ulu Temburong National Park"))
        self.assertEqual("Malaysia", country("Borneo: Sabah, Tenom"))
        self.assertEqual("United Kingdom", country(BioSample_Description="Wild Type; Cystic fibrosis; UK, Belfast"))
        self.assertEqual("Czech Republic", country(BioSample_Description="Burkholderia multivorans; cystic fibrosis; Prague, Czech Repulic; 157-1226A"))
        self.assertEqual("absent", country(BioSample_Description="Microbe sample from Lactobacillus mali"))
        self.assertEqual("absent", country(BioSample_Description="Pathogen: clinical or host-associated sample from Salmonella enterica subsp. enterica serovar Uganda"))
        self.assertEqual("Atlantic Ocean", country(Isolation_Source="Gulf of Mexico"))


if __name__ == "__main__":
    unittest.main()
