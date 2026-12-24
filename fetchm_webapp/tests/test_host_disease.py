"""Named diseases are filled, opposites are not, and the field contract is kept."""

import unittest

import app
from host_disease import diseases_in


def standardize(**fields):
    row = {column: "" for column in app.SPECIES_TSV_COLUMNS}
    row.update({key.replace("_", " "): value for key, value in fields.items() if key != "host_class"})
    hosts = {column: "" for column in app.HOST_STANDARDIZATION_COLUMNS}
    hosts.update({"Host_SD": "Homo sapiens", "Host_Phylum": "Chordata", "Host_Class": fields.get("host_class", "Mammalia")})
    row.update(hosts)
    row.update(app.standardize_secondary_metadata(row, hosts))
    return app.apply_managed_semantic_completion(row)


class HostDiseaseTests(unittest.TestCase):
    def check(self, cases):
        for value, expected in cases.items():
            with self.subTest(value):
                self.assertEqual(standardize(Host_Disease=value)["Host_Disease_SD"], expected)

    def test_named_diseases(self):
        self.check({
            "Gonorrhoea": "gonorrhea", "invasive pneumococcal disease": "invasive pneumococcal disease", "Typhoid fever": "typhoid fever", "paratyphoid fever": "paratyphoid fever",
            "Fowl typhoid": "fowl typhoid", "Cholera": "cholera", "Anthrax": "anthrax", "whooping cough": "pertussis", "COPD": "chronic obstructive pulmonary disease",
            "NASH/Fibrosis stage >=2": "fatty liver disease", "Gastric cancer": "gastric neoplasm", "arthritis, rheumatoid": "rheumatoid arthritis",
            "Bacterial wilt of tobacco": "bacterial wilt", "Lactococcosis": "lactococcosis", "Gram-negative bacterial infections": "infectious disease",
            "Clostridioides infections": "Clostridioides difficile infection",
        })
        self.assertEqual(standardize(Host_Disease="Cholera", host_class="Aves")["Host_Disease_SD"], "fowl cholera")

    def test_generic_labels_become_specific(self):
        self.check({"prosthetic joint infection": "prosthetic joint infection", "urinary infection": "urinary tract infection", "lung neoplasms": "lung neoplasm", "Infection": "infectious disease"})
        self.assertEqual(standardize(Isolation_Source="skin and toft tissue infection")["Host_Disease_SD"], "skin and soft tissue infection")

    def test_the_opposite_is_not_stated(self):
        for source in ("clone of PA01 monocultured in Synthetic Cystic Fibrosis Medium", "sputum from non-CF patient", "non cystic fibrosis", "no-sepsis neonate stool"):
            with self.subTest(source):
                self.assertEqual(standardize(Isolation_Source=source)["Host_Disease_SD"], "")
        self.check({"non-cystic fibrosis": "", "missing data, non cancer": "", "non-Hodgkin lymphoma": "lymphoma", "non-tuberculosis mycobacteria (NTM) infection": "nontuberculous mycobacterial disease", "non-cystic fibrosis bronchiectasis": "bronchiectasis",
                    "non-atrophic gastritis": "gastritis", "cystic fibrosis": "cystic fibrosis", "tuberculosis": "tuberculosis"})

    def test_the_field_holds_diseases_only(self):
        self.check(dict.fromkeys((
            "healthy", "carriage", "CPE colonization", "asymptomatic carrier", "Legionella pneumophila", "fever", "outbreak", "Land animals:Meat:Pork", "C. difficile colonization",
            "anthrax-like skin lesion", "botulism suspicion", "control/fibrosis stage 0", "commensal/ bacterial vaginosis", "yes",
        ), ""))

    def test_two_diseases_are_not_reduced_to_one(self):
        self.assertEqual(diseases_in("gonorrhea and syphilis"), ["gonorrhea", "syphilis"])
        self.check({"typhoid fever; anthrax": ""})

    def test_a_second_run_changes_nothing(self):
        for value in ("Gonorrhoea", "non-cystic fibrosis bronchiectasis", "lung neoplasms"):
            once = standardize(Host_Disease=value)
            self.assertEqual(app.apply_managed_semantic_completion(dict(once)), once)


if __name__ == "__main__":
    unittest.main()
