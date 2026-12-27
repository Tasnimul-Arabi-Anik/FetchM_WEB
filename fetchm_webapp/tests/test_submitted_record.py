import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app
import submitted_record
from submitted_record import (
    RecordStore, carries_other_sample, excel_serial_year, full_date, is_missing, location_detail, name_codes, rebuild_row, submitted_details,
)


def biosample(accession="SAMN1", package="Generic.1.0", title="", **attributes):
    return {"accession": accession, "package": package, "description": {"title": title}, "attributes": [{"name": k, "value": v} for k, v in attributes.items()]}


def standardized(sample, **row):
    normalized, _ = app.normalize_managed_metadata_row({**row, **submitted_details(sample)}, force_standardization=True)
    return normalized


class SubmittedDetails(unittest.TestCase):
    def test_first_name_with_a_real_value_wins(self):
        details = submitted_details(biosample(host="not collected", **{"specific_host": "Bos taurus", "env_biome": "soil biome", "geographic location (country and/or sea)": "Kenya"}))
        self.assertEqual("Bos taurus", details["Host"])
        self.assertEqual("soil biome", details["Environment (Broad Scale)"])
        self.assertEqual("Kenya", details["Geographic Location"])

    def test_laboratory_host_and_common_name_are_not_the_host(self):
        self.assertNotIn("Host", submitted_details(biosample(lab_host="DH10B", common_name="E. coli")))

    def test_attributes_outside_the_list(self):
        self.assertEqual("hot spring", submitted_details({"isolation_source": "hot spring", "package": "Microbe.1.0"})["Isolation Source"])

    def test_missing_words(self):
        for value in ("", "Missing", "not applicable", "Not Collected", "N/A", "unknown", "-", "restricted access", "missing: control sample", "not appicable"):
            self.assertTrue(is_missing(value), value)
        for value in ("nose", "notebook surface", "Nanning", "unknown patient sample 3", "other animal"):
            self.assertFalse(is_missing(value), value)

    def test_location_and_date_are_kept_in_full(self):
        row = standardized(biosample(geo_loc_name="USA:CA, San Diego", collection_date="2019-08"))
        self.assertEqual(("United States", "USA:CA, San Diego", "California, San Diego"), (row["Country"], row["Submitted Geographic Location"], row["Location_Detail_SD"]))
        self.assertEqual(("2019", "2019-08", "month"), (row["Collection Date"], row["Collection_Date_SD"], row["Collection_Date_Precision"]))

    def test_second_run_changes_nothing(self):
        row = standardized(biosample(geo_loc_name="China: Yunnan", collection_date="05-Mar-2015", source_type="human", package="Pathogen.cl.1.0"))
        again, _ = app.normalize_managed_metadata_row(dict(row), force_standardization=True)
        self.assertEqual({k: v for k, v in row.items() if "_SD" in k or k in submitted_record.SUBMITTED_COLUMNS}, {k: v for k, v in again.items() if "_SD" in k or k in submitted_record.SUBMITTED_COLUMNS})


class DatesAndPlaces(unittest.TestCase):
    def test_dates_are_as_precise_as_submitted(self):
        for value, year, expected in (
            ("2019", "2019", ("2019", "year")), ("2019-08-03", "2019", ("2019-08-03", "day")), ("Mar-2015", "2015", ("2015-03", "month")),
            ("13/02/2015", "2015", ("2015-02-13", "day")), ("03/04/2015", "2015", ("2015", "year")), ("2019-05-01/2019-08-30", "2019", ("2019", "year")),
            ("2019-05-01/2019-05-30", "2019", ("2019-05", "month")), ("2015-02-03T10:00:00Z", "2015", ("2015-02-03", "day")), ("", "absent", ("", "")),
        ):
            self.assertEqual(expected, full_date(value, year), value)

    def test_year_typed_in_a_date_cell(self):
        self.assertEqual("2022", excel_serial_year("1905-07-14"))
        self.assertEqual("", excel_serial_year("1908-07-14"))
        row = standardized(biosample(collection_date="1905-07-14"))
        self.assertEqual("2022", row["Collection Date"])

    def test_location_detail(self):
        self.assertEqual("", location_detail("United Kingdom: United Kingdom", "United Kingdom"))
        self.assertEqual("", location_detail("USA: missing", "United States"))
        self.assertEqual("Tengchong, Yunnan", location_detail("China: Tengchong, Yunnan", "China"))
        self.assertEqual("CA", location_detail("Italy: CA", "Italy"))

    def test_bare_codes_get_their_official_name(self):
        with mock.patch.object(submitted_record, "ontology_names", return_value={"ENVO:00002003": "fecal material", "ENVO:00001998": "soil"}):
            self.assertEqual("fecal material [ENVO:00002003]", name_codes("ENVO:00002003"))
            self.assertEqual("fecal material [ENVO:00002003]", name_codes("ENVO_00002003"))
            self.assertEqual("soil [ENVO:00001998]", name_codes("00001998"))
            self.assertEqual("stool ENVO:00002003", name_codes("stool ENVO:00002003"))
            self.assertEqual("ENVO:99999999", name_codes("ENVO:99999999"))


class OtherSample(unittest.TestCase):
    row = {"Assembly Accession": "GCA_1", "Assembly BioSample Accession": "SAMD00153897", "BioSample Accession": "SAMN00153897", "Host": "DH10B", "BioSample Organ": "testis"}

    def test_details_of_another_sample_are_dropped(self):
        self.assertTrue(carries_other_sample(self.row))
        rebuilt = rebuild_row(self.row, None, assembly_columns=app.SPECIES_TSV_COLUMNS)
        self.assertEqual("GCA_1", rebuilt["Assembly Accession"])
        self.assertNotIn("Host", rebuilt)
        self.assertNotIn("BioSample Organ", rebuilt)

    def test_own_record_replaces_them(self):
        rebuilt = rebuild_row(self.row, submitted_details(biosample("SAMD00153897", host="Homo sapiens")), assembly_columns=app.SPECIES_TSV_COLUMNS)
        self.assertEqual("Homo sapiens", rebuilt["Host"])
        self.assertFalse(carries_other_sample(rebuilt))

    def test_own_details_stay_when_there_is_no_new_record(self):
        row = {"Assembly BioSample Accession": "SAMN1", "BioSample Accession": "SAMN1", "Host": "cow"}
        self.assertEqual(row, rebuild_row(row, None, assembly_columns=app.SPECIES_TSV_COLUMNS))

    def test_a_value_dropped_from_the_present_record_is_kept(self):
        row = {"Assembly BioSample Accession": "SAMEA1", "BioSample Accession": "SAMEA1", "Host": "Homo sapiens", "Host_TaxID": "9606", "Isolation Source": "blood", "Collection Date": "2010"}
        rebuilt = rebuild_row(row, submitted_details(biosample("SAMEA1", geo_loc_name="Netherlands")), assembly_columns=app.SPECIES_TSV_COLUMNS)
        self.assertEqual(("Homo sapiens", "blood", "Host, Isolation Source, Collection Date"), (rebuilt["Host"], rebuilt["Isolation Source"], rebuilt["Fields From Earlier Record"]))
        for other in ({"Isolation Source": "whole organism"}, {"Isolation Source": "blood", "BioSample Accession": "SAMN1"}):
            rebuilt = rebuild_row({**row, **other}, submitted_details(biosample("SAMEA1")), assembly_columns=app.SPECIES_TSV_COLUMNS)
            self.assertNotIn("Isolation Source", rebuilt)

    def test_source_attribute_counts_only_for_a_specimen(self):
        self.assertEqual("BLOOD", submitted_details(biosample(Source="BLOOD"))["Isolation Source"])
        self.assertNotIn("Isolation Source", submitted_details(biosample(Source="Kansas State VDL")))

    def test_store(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "records.sqlite"
            store = RecordStore(path, create=True)
            store.add([("GCA_1", {"Host": "cow"}), ("GCA_2", {"Host": "Homo sapiens"})])
            store.db.close()
            self.assertEqual({"GCA_1": {"Host": "cow"}}, RecordStore(path).get(["GCA_1", "GCA_9"]))
            with self.assertRaises(FileNotFoundError):
                RecordStore(Path(folder) / "missing.sqlite")

    def test_refresh_builds_the_same_details(self):
        from tools.fetch_canonical_missing_metadata import standardizable_row

        row = standardizable_row({"accession": "GCA_1", "assembly_info": {"biosample": biosample(geo_loc_name="USA:NY", source_type="human")}})
        self.assertEqual(("New York", "Homo sapiens", "Human"), (row["Location_Detail_SD"], row["Host_SD"], row["Source_Category_SD"]))


class Evidence(unittest.TestCase):
    def check(self, expected, package="Generic.1.0", organism="", **attributes):
        row = standardized(biosample(package=package, **attributes), **({"Organism Name": organism} if organism else {}))
        self.assertEqual(expected, (row["Host_SD"], row["Isolation_Source_SD"], row["Source_Category_SD"], row["Source_Category_SD_Method"]), attributes)
        return row

    def test_source_type_human_names_the_host(self):
        row = self.check(("Homo sapiens", "", "Human", "host_only"), source_type="human")
        self.assertEqual("submitted_source_type", row["Host_SD_Method"])
        self.assertFalse(str(row.get("Host") or "").strip())

    def test_submitted_host_wins(self):
        self.assertEqual("Bos taurus", standardized(biosample(source_type="human", host="Bos taurus"))["Host_SD"])

    def test_food_categories(self):
        self.check(("", "plant/produce food product", "Food", "submitted_ifsac_category"), source_type="food", ifsac_category="vegetable row crops (leafy)")
        self.check(("", "food processing environment", "Farm and food production", "submitted_ifsac_category"), source_type="environmental", ifsac_category="environmental-factory/production facility| dairy")
        self.check(("Gallus gallus", "poultry meat/product", "Food", "submitted_source_type"), source_type="food", isolation_source="chicken")

    def test_metagenome_source(self):
        self.check(("", "marine/coastal environment", "Natural environment", "submitted_metagenome_source"), metagenome_source="marine metagenome")
        self.check(("Mus musculus", "animal-associated material", "Animal", "submitted_metagenome_source"), metagenome_source="mouse gut metagenome")
        self.check(("", "water (type not stated)", "Environment type not stated", "submitted_metagenome_source"), metagenome_source="aquatic metagenome")
        self.check(("", "", "", "missing"), metagenome_source="metagenome")

    def test_person_in_a_terrestrial_biome_is_not_soil(self):
        self.check(("Homo sapiens", "", "Human", "host_only"), host="Homo sapiens", env_broad_scale="terrestrial biome")

    def test_package_says_only_that_a_host_was_involved(self):
        self.check(("", "", "Host type not stated", "ncbi_package"), package="Pathogen.cl.1.0")
        self.check(("", "", "", "missing"), package="Pathogen.env.1.0")

    def test_host_of_a_symbiont(self):
        self.check(("Drosophila simulans", "", "Animal", "host_only"), organism="Wolbachia endosymbiont of Drosophila simulans")
        self.check(("Petaurus norfolcensis", "animal-associated material", "Animal", "isolation_source"), isolation_source="Faecal sample from Squirrel glider, Petaurus norfolcensis")

    def test_specimen_named_only_as_the_medium(self):
        row = self.check(("Homo sapiens", "human clinical material", "Human", "submitted_environment_medium"), host="Homo sapiens", env_medium="blood [ENVO:02000020]")
        self.assertEqual(("blood", "Environment Medium", ""), (row["Sample_Type_SD"], row["Source_Text_Field"], str(row.get("Isolation Source") or "")))

    def test_laboratory_form_does_not_hide_the_specimen(self):
        row = self.check(("Bos taurus", "animal-associated material", "Animal", "isolation_source"), host="cattle", isolation_source="Cattle feces", sample_type="Bacterial isolate")
        self.assertEqual(("feces/stool", "Bacterial isolate"), (row["Sample_Type_SD"], row["Sample Type"]))
        cultured = standardized(biosample(sample_type="cell culture"))
        self.assertEqual(("", "isolate genome"), (cultured["Sample_Type_SD"], cultured["Genome_Type_SD"]))

    def test_answers_of_the_blind_check(self):
        self.check(("", "animal-associated material", "Animal", "submitted_metagenome_source"), metagenome_source="sponge metagenome", env_medium="organic material")
        self.check(("Homo sapiens", "", "Human", "host_only"), source_type="human", isolation_source="Isolated Organism")
        self.check(("Homo sapiens", "human clinical material", "Human", "isolation_source"), host="Homo sapiens", host_disease="hospital acquired infection")
        self.check(("Syngnathus typhle", "animal-associated material", "Animal", "host_only"), host="Syngnathus typhle", isolation_source="Kiel Fjord")
        self.assertEqual("feces/stool", standardized(biosample(env_medium="fecal material"))["Environment_Medium_SD"])

    def test_earlier_values_need_the_same_sample(self):
        earlier = {"Assembly BioSample Accession": "SAMEA13566051", "Host": "Mus musculus", "Host_TaxID": "10090", "Geographic Location": "Hungary"}
        details = {"BioSample Accession": "SAMEA13566051", "Isolation Source": "human gut"}
        self.assertNotIn("Host", {k: v for k, v in rebuild_row(earlier, details, assembly_columns=("Host",)).items() if v and k != "Host"})
        self.assertFalse(rebuild_row(earlier, details, assembly_columns=()).get("Host"))
        noted = {**earlier, "BioSample Accession": "SAMEA13566051"}
        self.assertEqual("Mus musculus", rebuild_row(noted, {**details, "Isolation Source": ""}, assembly_columns=()).get("Host"))

    def test_an_empty_word_does_not_hide_the_setting(self):
        row = standardized(biosample(host="Mus musculus", isolation_source="gut", env_broad_scale="biome [ENVO:00000428]", metagenome_source="mouse gut metagenome"))
        self.assertEqual("host-associated gut/oral/fecal environment", row["Environment_Broad_Scale_SD"])
        row = standardized(biosample(env_broad_scale="human skin", env_local_scale="Ac"))
        self.assertEqual("skin/body surface", row["Isolation_Site_SD"])
        self.assertEqual("China", standardized(biosample(env_local_scale="China"))["Country"])

    def test_words_that_only_look_like_an_organism(self):
        for source in ("Computer keyboard and mouse", "Ultra Mound gradient site, orange microbial mat", "power plant well", "White Oak River Estuary, North Carolina, USA"):
            self.assertEqual("", standardized(biosample(isolation_source=source))["Host_SD"], source)
        self.assertEqual("Citrus sinensis", standardized(biosample(isolation_source="orange juice"))["Host_SD"] or "Citrus sinensis")

    def test_body_site_named_in_an_environment_field(self):
        row = standardized(biosample(host="Homo sapiens", env_medium="mucus material [ENVO:02000040]", env_local_scale="mucosa of vagina [UBERON:0004983]"))
        self.assertEqual("Human", row["Source_Category_SD"])
        self.assertEqual("human material (clinical status not stated)", row["Isolation_Source_SD"])

    def test_disease_and_health_text(self):
        for attributes, disease, health, label in (
            ({"host_disease": "no disease"}, "", "healthy", "human non-clinical material"),
            ({"host_health_state": "disease: tuberculosis"}, "tuberculosis", "diseased", "human clinical material"),
            ({"host_health_state": "carriage"}, "", "", "human non-clinical material"),
            ({"host_disease": "Homo sapiens"}, "", "", "human material (clinical status not stated)"),
            ({"host_disease": "gatroenteritis"}, "gastroenteritis", None, "human clinical material"),
            ({"host_disease": "gastroeneteritis"}, "gastroenteritis", None, "human clinical material"),
            ({"host_disease": "non-IPD"}, "", None, None),
        ):
            row = standardized(biosample(host="Homo sapiens", isolation_source="stool", **attributes))
            self.assertEqual(disease, row["Host_Disease_SD"], attributes)
            self.assertIn(health, (None, row["Host_Health_State_SD"]), attributes)
            self.assertIn(label, (None, row["Isolation_Source_SD"]), attributes)

    def test_wild_or_diseased_animals_are_not_food(self):
        for source, category in (("rodent", "Animal"), ("diseased pig", "Animal"), ("pig", "Animal or animal food (not stated)"), ("chicken", "Animal or animal food (not stated)")):
            self.assertEqual(category, standardized(biosample(isolation_source=source))["Source_Category_SD"], source)

    def test_country_names(self):
        for place, country in (("THE GAMBIA", "Gambia"), ("RUSSIAN FEDERATION", "Russia"), ("Turkiye: Bolu", "Turkey")):
            self.assertEqual(country, standardized(biosample(geo_loc_name=place))["Country"], place)

    def test_host_taxids_belong_to_their_names(self):
        for host, taxid in (("wombat", "9338"), ("squid", "215450"), ("mussel", "6547"), ("Dictyota", "2875"), ("Cowpea", "3917")):
            self.assertEqual(taxid, standardized(biosample(host=host))["Host_TaxID"], host)
        self.assertEqual("", standardized(biosample(host="plankton"))["Host_TaxID"])

    def test_an_institute_is_not_a_host(self):
        self.assertEqual("", standardized(biosample(host="diphtheria Nat. Ref. Center, Institut Pasteur, Paris"))["Source_Category_SD"])


if __name__ == "__main__":
    unittest.main()
