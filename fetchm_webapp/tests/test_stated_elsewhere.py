"""Labels taken from words outside their own field (found in the blind test of 10,000 genomes)."""
import unittest

from final_labels import genome_type
from place_from_coordinates import place_from_coordinates
from reviewed_labels import animal_of_meat
from stated_elsewhere import _disease, _health, _ICE, _NOT_ICE, _site, _specimen, _status, about, person_in_text, poultry
from submitted_record import submitted_details


def person(**extra):
    return {"Source_Category_SD": "Human", "Host": "Homo sapiens", **extra}


class StatedElsewhereTests(unittest.TestCase):
    def test_a_person_named_in_the_title(self):
        for text, source, expected in (
            ("Human stool", "", True), ("Human", "", True), ("Genome sequenced isolate from paediatric patient biopsy", "", True),
            ("isolate obtained from a nasopharyngeal swab collected from a infant participating in a study", "nasopharyngeal swab", True),
            ("Cultured bacterial isolate from the human gut for complete genome sequencing", "", True), ("isolated from a mouse given human feces", "", False),
            ("isolates from patients and hospital environment", "", False), ("Human pathogen", "", False), ("isolated from a patient", "soil", False), ("", "breast milk", True),
        ):
            row = {"BioSample Title": "x1", "BioSample Description": text, "Isolation Source": source, "Organism Name": "Vibrio cholerae"}
            self.assertEqual(expected, bool(person_in_text(row)), text or source)
        self.assertFalse(person_in_text({"Host": "Sus scrofa", "BioSample Description": "Human stool"}))
        self.assertTrue(poultry({"Isolation Source": "Poultry"}))
        self.assertFalse(poultry({"Isolation Source": "Poultry farm"}))
        self.assertFalse(poultry({"Isolation Source": "poultry", "Host": "Gallus gallus"}))

    def test_disease_in_the_title(self):
        for organism, text, source, expected in (
            ("Escherichia coli", "Bloodstream infection-associated Escherichia coli isolate from human blood", "blood culture", "sepsis/bacteremia"),
            ("Streptococcus pyogenes", "emm1_iGAS_upsurge_2022_2023_invasive_dataset", "clinical samples", "invasive group A streptococcal disease"),
            ("Streptococcus pyogenes", "emm1_iGAS_upsurge_2022_2023_non_invasive_dataset", "clinical samples", ""),
            ("Streptococcus pneumoniae", "IPD isolates from INDIA", "CSF", "invasive pneumococcal disease"), ("Pseudomonas aeruginosa", "P. aeruginosa cystic fibrosis isolate", "human", "cystic fibrosis"),
            ("Mycobacterium tuberculosis", "Generic sample from Mycobacterium tuberculosis TB_RSA100", "", ""), ("Klebsiella quasipneumoniae", "Intestinal Klebsiella pneumoniae isolate from human fecal sample", "stool", ""),
            ("Streptococcus pneumoniae", "swab collected from a infant participating in the Childhood Asthma Study", "nasopharyngeal swab", ""), ("Listeria monocytogenes", "Listeriosis outbreak linked to meat products", "", ""),
            ("Klebsiella pneumoniae", "", "abscess", "abscess"), ("Klebsiella pneumoniae", "", "Wound/Abscess", ""),
        ):
            self.assertEqual(expected, _disease(person(**{"Organism Name": organism, "BioSample Title": text, "Isolation Source": source})), text or source)
        self.assertEqual("cholera", _disease(person(**{"Organism Name": "Vibrio cholerae", "Host Disease": "cholerae"})))
        self.assertEqual("wound infection", _disease(person(**{"Host_Disease_SD": "infectious disease", "Isolation_Site_SD": "wound", "Isolation Source": "wound"})))

    def test_health(self):
        for stated, expected in (("Pulmonary hemorrhage", "diseased"), ("esophagitis", "diseased"), ("Non-diarrhea", ""), ("colonization", ""), ("Klebsiella", ""), ("disease", ""), ("no infection", "")):
            self.assertEqual(expected, _health(person(**{"Host Disease": stated})), stated)
        self.assertEqual("healthy", _health(person(**{"BioSample Description": "Strain from feces of healthy volunteer"})))
        self.assertEqual("asymptomatic", _health(person(**{"BioSample Title": "strains isolated from asymptomatic carriers.(094)"})))
        self.assertEqual("", _health(person(**{"BioSample Title": "bacteria of patients and healthy volunteers"})))

    def test_clinical_only_with_words_for_it(self):
        base = person(Isolation_Source_SD="human material (clinical status not stated)", Sample_Type_SD="feces/stool", **{"Isolation Source": "stool"})
        self.assertEqual("human clinical material", _status({**base, "BioSample Title": "clinical isolates"}))
        self.assertEqual("", _status({**base, "BioSample Title": "Pathogen: clinical or host-associated sample from Escherichia coli"}))
        self.assertEqual("", _status({**base, "BioSample Title": "clinical isolates and environmental isolates from the hospital environment"}))
        self.assertEqual("human non-clinical material", _status({**base, "Isolation Source": "Surveillance"}))
        self.assertEqual("", _status({**base, "Isolation Source": "hospital"}))

    def test_specimen(self):
        for text, source, expected in (
            ("Bacterial isolate cultured from a facael sample", "", "feces/stool"), ("Clinical isolate from blood culture", "Patient visiting hospital", "blood"), ("rectal swab", "screening sample", "rectal/perianal swab"),
            ("Rectal swab or faeces from pregnant woman", "", ""), ("Clinical isolate from blood culture", "sputum", ""), ("wound swab and blood culture isolates", "", ""),
        ):
            self.assertEqual(expected, _specimen({"Source_Category_SD": "Human", "BioSample Description": text, "Isolation Source": source}), text)

    def test_site(self):
        for sample, group, source, present, expected in (
            ("sputum", "Human", "sputum", "respiratory tract", "lower respiratory tract/bronch/pleural cavity"), ("sputum", "Human", "oropharynx, sputum, or lavage", "respiratory tract", None), ("cerebrospinal fluid", "Human", "CSF", "", "sterile body site"),
            ("biopsy/tissue", "Human", "Burn tissue", "", "wound"), ("biopsy/tissue", "Human", "tissue", "", "organ/tissue site"), ("milk", "Animal", "milk", "", "breast"), ("milk", "Animal", "bulk tank milk", "", None), ("gastric tissue/biopsy", "Human", "gastric biopsy", "gastrointestinal tract", "stomach"),
            ("", "Food", "chicken thigh with skin", "skin/body surface", ""), ("blood", "Human", "blood", "", None), ("urine", "Human", "UTI", "", "urogenital tract"),
        ):
            self.assertEqual(expected, _site({"Sample_Type_SD": sample, "Source_Category_SD": group, "Isolation Source": source, "Isolation_Site_SD": present}), source)

    def test_rinse_keeps_its_animal(self):
        self.assertEqual(("Gallus gallus", "9031"), animal_of_meat({"Sample_Type_SD": "carcass swab/rinse", "Source_Category_SD": "Food", "Isolation Source": "chicken - young chicken carcass rinse (post-chill)"}))
        self.assertEqual(("", ""), animal_of_meat({"Sample_Type_SD": "carcass swab/rinse", "Source_Category_SD": "Food", "Isolation Source": "carcass swab"}))

    def test_ice_is_water(self):
        self.assertTrue(_ICE.search("glacier metagenome"))
        self.assertTrue(_NOT_ICE.search("glacier forefield soil"))

    def test_genome_type(self):
        self.assertEqual("isolate genome", genome_type({"Organism Name": "Vibrio sp. V17", "BioSample Title": "GCF_002241335.1"})[0])
        for organism, title in (("uncultured bacterium", "x"), ("Tannerella sp. CAG:51", "x"), ("Klebsiella sp. 1", "bin 12 of a metagenome"), ("Solemya velum gill symbiont", "x"), ("Alphaproteobacteria bacterium", "x")):
            self.assertEqual("", genome_type({"Organism Name": organism, "BioSample Title": title})[0], organism)

    def test_year_and_small_islands(self):
        details = submitted_details({"attributes": [{"name": "year", "value": "2005"}, {"name": "Source Site", "value": "Blood"}]})
        self.assertEqual(("2005", "Blood"), (details["Collection Date"], details["Isolation Source"]))
        self.assertEqual("2010", submitted_details({"attributes": [{"name": "year", "value": "2005"}, {"name": "collection_date", "value": "2010"}]})["Collection Date"])
        self.assertEqual("Pacific Ocean", place_from_coordinates("10.28990000 -109.20275000"))
        self.assertEqual("Greenland", place_from_coordinates("70.95740000 -53.59890000"))

    def test_the_form_is_no_evidence(self):
        self.assertEqual("", about({"BioSample Title": "Pathogen: clinical or host-associated sample from Escherichia coli", "BioSample Description": "Pathogen: clinical or host-associated sample from Escherichia coli", "Organism Name": "Escherichia coli"}))


if __name__ == "__main__":
    unittest.main()
