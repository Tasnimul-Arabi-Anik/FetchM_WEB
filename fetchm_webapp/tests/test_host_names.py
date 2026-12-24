import csv
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app import ensure_managed_metadata_schema
from host_names import names_in, not_this_host


def host(**attributes):
    return ensure_managed_metadata_schema(dict(attributes), force_standardization=True)["Host_SD"]


class HostNames(unittest.TestCase):
    def test_submitted_names_stay_exact(self):
        for name, expected in {
            "Teratoscincus przewalskii": "Teratoscincus przewalskii", "roe deer": "Capreolus capreolus", "Black Tiger Shrimp": "Penaeus monodon", "cattle tick": "Rhipicephalus microplus", "Giant panda": "Ailuropoda melanoleuca",
            "Citrus reticulata": "Citrus reticulata", "Beta vulgaris - seed": "Beta vulgaris", "Pseudoceratina sp.": "Pseudoceratina", "human": "Homo sapiens", "cow": "Bos taurus", "Sus scrofa scrofa": "Sus scrofa", "chicken": "Gallus gallus",
            "Ariolimax": "Ariolimax", "Hospital surface": "", "Eucalyptus urophylla x E. maidenii": "Eucalyptus", "Chondrilla sp. (in: sponges)": "Chondrilla",
        }.items():
            self.assertEqual(expected, host(Host=name), name)

    def test_names_in_the_isolation_source(self):
        for text, expected in {
            "Faecal sample from Swamp wallaby, Wallabia bicolor": "Wallabia bicolor", "Cucumis sativus rhizosphere": "Cucumis sativus", "Feces of Gorilla beringei beringei": "Gorilla beringei beringei", "whole black pepper": "Piper nigrum",
            "Rock nearby Barbacenia macrantha specimens": "", "Niviventer confucianus tick": "Ixodida", "human feces": "Homo sapiens", "adult pink bollworm": "Pectinophora gossypiella",
        }.items():
            self.assertEqual(expected, host(**{"Isolation Source": text}), text)

    def test_words_that_are_not_a_host(self):
        for text in ("Sponge Walkin cooler - floor", "human, animal or environmental", "animal feed", "waste water treatment plant", "low density polyethylene from waste management plant", "seal of a bathtub", "herbal tea", "apple snail"):
            self.assertEqual("", host(**{"Isolation Source": text}), text)
        self.assertFalse(not_this_host("Porifera", "marine sponge"))
        self.assertFalse(not_this_host("Viridiplantae", "plant roots"))

    def test_two_hosts_in_one_text_are_not_decided(self):
        self.assertEqual(2, len(names_in("Onychostoma simum; Claea dabryi")))
        self.assertEqual("Actinopterygii", host(**{"Isolation Source": "fish gut; co-assembled from multi-host: Onychostoma simum; Claea dabryi"}))

    def test_algae_and_lichens_are_not_animals(self):
        for name in ("Nannochloropsis oceanica", "Breviolum psygmophilum", "Cladonia diversa"):
            self.assertEqual("Other host (alga, fungus, protist)", ensure_managed_metadata_schema({"Host": name}, force_standardization=True)["Source_Category_SD"], name)

    def test_files_are_consistent(self):
        rows = list(csv.DictReader((ROOT / "standardization" / "host_names_from_taxonomy.csv").open(encoding="utf-8")))
        self.assertEqual(len(rows), len({row["phrase"] for row in rows}))
        self.assertTrue(all(row["taxid"].isdigit() and "eukaryota" in row["broader_names"] for row in rows))
        labels = list(csv.DictReader((ROOT / "standardization" / "host_label_names.csv").open(encoding="utf-8")))
        names = {(row["label"], row["label_taxid"]) for row in labels}
        self.assertFalse(any((row["name"], row["taxid"]) in names for row in labels))


if __name__ == "__main__":
    unittest.main()
