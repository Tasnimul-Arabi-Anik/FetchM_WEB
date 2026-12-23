"""Regression cases from the 24 December 2026 multi-species standardization audit."""

import unittest

import app
from phrase_context import is_food_facility, is_not_a_source, resolve_phrases


def standardize(**fields):
    row = {column: "" for column in app.SPECIES_TSV_COLUMNS}
    row.update({key.replace("_", " "): value for key, value in fields.items()})
    host = {column: "" for column in app.HOST_STANDARDIZATION_COLUMNS}
    return app.standardize_secondary_metadata(row, host)


class PhraseContextTests(unittest.TestCase):
    def check(self, raw, **expected):
        result = standardize(Isolation_Source=raw)
        for column, value in expected.items():
            with self.subTest(raw=raw, column=column):
                self.assertEqual(result[column], value)

    def test_industrial_plants_are_not_vegetation(self):
        for raw in ("processing plant", "waste water treatment plant", "Salmon processing plant",
                    "poultry cook plant A - Raw_side Pipe Drain_1a"):
            result = standardize(Isolation_Source=raw)
            with self.subTest(raw=raw):
                self.assertNotIn("plant-associated", " ".join(str(v) for v in result.values()))
        self.check("infected plant", Isolation_Source_SD="plant-associated material")

    def test_food_facility_is_not_food_and_keeps_the_specimen(self):
        self.check("meat processing facility", Isolation_Source_SD="food processing environment",
                   Environment_Broad_Scale_SD="food-associated environment")
        self.check("poultry cook plant A - Raw_side Pipe Drain_1a", Sample_Type_SD="drain", Environment_Local_Scale_SD="",
                   Isolation_Source_SD="food processing environment")
        self.assertFalse(is_food_facility("chicken carcass from poultry processing plant"))
        self.check("Ground beef from beef processing plant", Isolation_Source_SD="beef/meat product")

    def test_body_phrases_are_not_landscape(self):
        self.check("mid-stream urine", Sample_Type_SD="urine", Environment_Medium_SD="", Environment_Local_Scale_SD="")
        self.check("blood stream", Environment_Medium_SD="", Environment_Local_Scale_SD="")
        self.check("ear canal swab", Sample_Type_SD="ear swab", Environment_Local_Scale_SD="")
        self.check("cervical canal", Environment_Local_Scale_SD="")
        self.check("stream water", Environment_Local_Scale_SD="stream")
        self.check("canal water", Environment_Local_Scale_SD="canal")

    def test_negation(self):
        result = standardize(Isolation_Source="Non-hospital wastewater")
        self.assertEqual(result["Environment_Medium_SD"], "wastewater")
        self.assertNotIn("hospital", " ".join(str(v) for v in result.values()))
        self.check("hospital wastewater", Environment_Medium_SD="hospital wastewater")
        self.check("Non-wound abdominal", Isolation_Site_SD="")

    def test_species_name_is_not_a_disease(self):
        for raw in ("Klebsiella pneumoniae infection", "Streptococcus pneumoniae infection"):
            self.assertEqual(standardize(Host_Disease=raw)["Host_Disease_SD"], "infectious disease")
        self.assertEqual(standardize(Host_Disease="Pneumoniae")["Host_Disease_SD"], "")
        self.assertEqual(standardize(Host_Disease="hospital acquired pneumonia")["Host_Disease_SD"], "pneumonia")

    def test_specimen_beats_collection_device(self):
        for raw in ("urine from catheter", "catheter urine", "URINE_CATHETER (INDWELLING)"):
            self.check(raw, Sample_Type_SD="urine")
        self.check("catheter", Sample_Type_SD="catheter")
        self.check("cerebrospinal fluid", Sample_Type_SD="cerebrospinal fluid")
        self.check("FLUID (BODY)_SPUTUM (COUGHED)", Sample_Type_SD="sputum")

    def test_animals_are_not_food_or_water(self):
        self.check("animal-cattle-dairy cow", Isolation_Source_SD="", Environment_Broad_Scale_SD="")
        self.check("Dairy barn", Isolation_Source_SD="agricultural environment")
        self.check("dairy product", Isolation_Source_SD="dairy food")
        self.check("Food Animal", Isolation_Source_SD="", Sample_Type_SD="")
        self.check("Marine Oyster", Environment_Medium_SD="", Isolation_Source_SD="seafood/aquatic food product")
        self.check("broiler", Sample_Type_SD="")
        self.check("broiler environment - boot swab", Isolation_Source_SD="environmental material")
        self.check("broiler, feces", Sample_Type_SD="feces/stool")

    def test_non_sources_are_not_echoed(self):
        for raw in ("Guyana", "China:Shenzhen", "N", "Non determined"):
            self.check(raw, Isolation_Source_SD="")
        countries = app.COUNTRY_NAMES
        self.assertFalse(is_not_a_source("turkey", countries))
        self.assertFalse(is_not_a_source("cooling tower", countries))

    def test_plain_text_is_untouched(self):
        for raw in ("river sediment", "chicken breast", "plant root", "soil"):
            self.assertEqual(resolve_phrases(raw), raw)


if __name__ == "__main__":
    unittest.main()
