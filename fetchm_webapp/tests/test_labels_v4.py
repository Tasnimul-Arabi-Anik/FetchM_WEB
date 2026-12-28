"""Mistakes found in the accuracy check of version 3, one test for each group."""

import unittest

import app
import host_disease
from final_labels import genome_type
from submitted_record import rebuild_row, submitted_details


def label(attributes, organism="Salmonella enterica", package="Generic.1.0", title="", **columns):
    details = submitted_details({"accession": "SAMN1", "package": package, "description": {"title": title}, "attributes": [{"name": name, "value": value} for name, value in attributes.items()]})
    row = rebuild_row({"Assembly Accession": "GCA_000000001.1", "Organism Name": organism, **columns}, details, assembly_columns=app.SPECIES_TSV_COLUMNS)
    return app.normalize_managed_metadata_row(row, force_standardization=True)[0]


class DiseaseTests(unittest.TestCase):
    def disease(self, text, organism="Klebsiella pneumoniae", source="", before=""):
        row = {"Host Disease": text, "Organism Name": organism, "Isolation Source": source, "Host_Disease_SD": before}
        host_disease.finalize_host_disease(row, broad=lambda value: "", ontology_ids={})
        return row["Host_Disease_SD"]

    def test_invasive_disease_is_named_after_the_species(self):
        for organism, name in (("Streptococcus pyogenes", "invasive group A streptococcal disease"), ("Streptococcus agalactiae 18RS21", "group B streptococcal infection"), ("Streptococcus pneumoniae", "invasive pneumococcal disease")):
            for text in ("invasive disease", "Invasive infection"):
                self.assertEqual(self.disease(text, organism, before="infectious disease"), name)
            for text in ("non-invasive", "Non-Invasive disease", "carriage"):
                self.assertEqual(self.disease(text, organism), "")
        self.assertEqual(self.disease("symptomatic infection", "Streptococcus pyogenes"), "group A streptococcal infection")
        self.assertEqual(self.disease("Infection", "Streptococcus pyogenes"), "infectious disease")

    def test_species_name_is_not_a_misspelled_disease(self):
        for text in ("Klebsiella pneumoniae infection", "K. pneumoniae infecTissueon"):
            self.assertEqual(self.disease(text, before="infectious disease"), "infectious disease")

    def test_one_letter_wrong(self):
        for text, name in (("Urinaty tract infection", "urinary tract infection"), ("Pnuemonia", "pneumonia"), ("Saepticemia", "sepsis/bacteremia"), ("Bloddstream Infection", "sepsis/bacteremia")):
            self.assertEqual(self.disease(text, before="infectious disease"), name, text)

    def test_named_diseases(self):
        for text, name in (("STEC infection", "Shiga toxin-producing Escherichia coli infection"), ("Myelodysplastic syndromes", "myelodysplastic syndrome"), ("Rickettsiosis", "rickettsiosis"), ("Lung abscess", "lung abscess"),
                           ("Endometrial inflammation", "endometritis"), ("Asymptomatic bacteriuria", "bacteriuria"), ("STEC diarrhoeal disease", "diarrheal disease"), ("Cystitis and pyometra", "")):
            self.assertEqual(self.disease(text, "Escherichia coli"), name, text)

    def test_every_disease_label_has_an_ontology_term(self):
        from final_labels import ontology_terms
        for name in ("rickettsiosis", "lung abscess", "myelodysplastic syndrome", "hematologic disease", "Shiga toxin-producing Escherichia coli infection"):
            self.assertIn(("Host_Disease_SD", name), ontology_terms())


class SourceTests(unittest.TestCase):
    def check(self, attributes, category, source=None, sample=None, **more):
        row = label(attributes, **more)
        self.assertEqual(row["Source_Category_SD"], category, attributes)
        if source is not None:
            self.assertEqual(row["Isolation_Source_SD"], source, attributes)
        if sample is not None:
            self.assertEqual(row["Sample_Type_SD"], sample, attributes)
        return row

    def test_food_is_not_a_patient(self):
        self.check({"isolation_source": "ready to eat product ham sliced", "source_type": "food"}, "Food")
        self.check({"isolation_source": "Fluid - Food; Food; Dairy Products; Heat processed (pasteurized) - Pasteurized liquid milk - whole; Pasteurized"}, "Food", "dairy food")
        self.check({"isolation_source": "thigh with skin", "host": "chicken"}, "Food", "poultry meat/product", "chicken meat")
        self.check({"isolation_source": "dried senna leaves", "source_type": "food"}, "Food", "plant/produce food product")
        self.check({"isolation_source": "chicken salad", "source_type": "food"}, "Food", sample="ready-to-eat/mixed food")

    def test_an_animal_at_slaughter_is_still_an_animal(self):
        self.check({"isolation_source": "animal-cattle-steer", "source_type": "food", "host": "Bovine"}, "Animal", "animal-associated material")

    def test_feed_and_treats(self):
        row = self.check({"isolation_source": "dog treat", "source_type": "food"}, "Farm and food production", "animal feed", "pet food/treat")
        self.assertEqual(row["Host_SD"], "")

    def test_animal_with_a_disease_is_clinical(self):
        self.check({"isolation_source": "milk", "host": "Bos taurus", "host_disease": "Mastitis"}, "Animal", "animal clinical material")
        self.check({"isolation_source": "feces", "host": "Bos taurus", "host_health_state": "healthy"}, "Animal", "animal-associated material")

    def test_places(self):
        self.check({"env_broad_scale": "sediments", "env_local_scale": "mangrove sediments", "env_medium": "soil"}, "Natural environment", "marine/coastal environment", "coastal/tidal sediment")
        self.check({"isolation_source": "Tibetan lacustrine sediment"}, "Natural environment", "freshwater/inland water")
        self.check({"isolation_source": "Environment (Trash Bin)"}, "Wastewater and engineered", "built environment")
        self.check({"isolation_source": "ballast tank"}, "Environment type not stated", "water (type not stated)")
        self.check({"isolation_source": "soil", "env_local_scale": "Forest"}, "Natural environment", sample="forest soil")

    def test_specimen_in_other_fields(self):
        row = self.check({"specimen": "Swab nose/throat/perineum", "specimen_class": "Screening", "host": "Homo sapiens"}, "Human", "human non-clinical material")
        self.assertEqual(row["Host_Disease_SD"], "")
        row = self.check({"source": "BLOOD", "clinical_manifestation": "PNEUMONIA", "host": "Homo sapiens"}, "Human", "human clinical material", "blood")
        self.assertEqual(row["Host_Disease_SD"], "pneumonia")
        self.check({"isolation_source": "stool", "sample_origin": "colonization", "host": "Homo sapiens"}, "Human", "human non-clinical material")
        # The laboratory that sent the strain and a swab without a place are not a source.
        self.assertNotIn("Isolation Source", submitted_details({"attributes": [{"name": "source", "value": "NCTC"}, {"name": "samp_mat_type", "value": "swab specimen"}]}))

    def test_list_of_specimens(self):
        self.check({"isolation_source": "sputum, bile, bronchoalveolar lavage fluid (BALF), blood and other clinical specimens", "host": "Homo sapiens"}, "Human", sample="clinical specimen (type not stated)")


class HostTests(unittest.TestCase):
    def test_female_insect_is_not_a_woman(self):
        row = label({"host": "Singhiella simplex", "isolation_source": "female abdomens"}, organism="Candidatus Portiera aleyrodidarum")
        self.assertNotEqual(row["Host_SD"], "Homo sapiens")
        self.assertEqual(row["Source_Category_SD"], "Animal")

    def test_people_are_still_found(self):
        for host in ("patient", "Homo sapinens"):
            self.assertEqual(label({"host": host, "isolation_source": "blood"})["Host_SD"], "Homo sapiens", host)

    def test_sponge_on_a_reef(self):
        self.assertEqual(label({"host": "Pseudoceratina sp.", "isolation_source": "coral reef"})["Host_Phylum"], "Porifera")


class SmallFaultTests(unittest.TestCase):
    """Faults seen while reading the changes of the full trial."""

    def test_a_named_disease_beside_a_general_infection(self):
        for text, wanted in (("Pancreatitis, lung infection", "pancreatitis"), ("Diarrhea - Salmonella infection", "diarrheal disease"),
                             ("Pulmonary infection, renal insufficiency, diabetes", "respiratory infection"), ("Cerebral hemorrhage, pulmonary infection", "respiratory infection")):
            self.assertEqual(label({"host": "Homo sapiens", "host_disease": text})["Host_Disease_SD"], wanted, text)

    def test_pig_ear(self):
        self.assertEqual(label({"host": "Sus scrofa", "sample_type": "pig ear"})["Isolation_Source_SD"], "animal-associated material")
        self.assertEqual(label({"isolation_source": "pig ear", "source_type": "food"})["Isolation_Source_SD"], "animal feed")

        self.assertEqual(label({"isolation_source": "Pig ear pet treat"})["Isolation_Source_SD"], "animal feed")

    def test_plants_that_are_not_eggs_or_meat(self):
        self.assertEqual(label({"isolation_source": "Egg plant", "source_type": "food"})["Isolation_Source_SD"], "plant/produce food product")
        self.assertNotEqual(label({"isolation_source": "plant-based meat", "source_type": "food"})["Isolation_Source_SD"], "meat product")


class GenomeTypeTests(unittest.TestCase):
    def test_isolates_without_a_package(self):
        self.assertEqual(genome_type({"Organism Name": "Escherichia coli", "Submitted Checklist": "ERC000028"})[0], "isolate genome")
        self.assertEqual(genome_type({"Organism Name": "Escherichia coli", "Organism Infraspecific Names Strain": "ED1a"}), ("isolate genome", "strain_name"))
        self.assertEqual(genome_type({"Organism Name": "Staphylococcus aureus", "BioSample Description": "S. aureus clinical isolate"})[0], "isolate genome")

    def test_uncultured_stay_open(self):
        for name in ("Candidatus Portiera aleyrodidarum", "uncultured bacterium", "Wolbachia endosymbiont of Culex", "Microgenomates bacterium SCGC AAA011-L6"):
            self.assertEqual(genome_type({"Organism Name": name, "Organism Infraspecific Names Strain": "x1"})[0], "", name)
        self.assertEqual(genome_type({"Organism Name": "Escherichia coli"}), ("isolate genome", "no_sign_of_metagenome"))


if __name__ == "__main__":
    unittest.main()
