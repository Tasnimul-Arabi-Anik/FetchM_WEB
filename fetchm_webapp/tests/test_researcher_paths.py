"""Several values, "contains", smaller sets, own lists, serotypes and the place of genomes without an NCBI number."""

import csv
import io
import os
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
from werkzeug.datastructures import MultiDict

import app
import dataset_production_store as store
import report_explore
import taxonomy_files
from serotype import serotype_of
from submitted_record import submitted_details
from test_metadata_standardization_regressions import isolated_initialized_app_client

HEADER = ["Assembly Accession", "Assembly BioSample Accession", "Assembly BioProject Accession", "Taxonomy Species", "Country", "Isolation_Source_SD", "Sample_Type_SD", "Sample_Type_SD_Broad",
          "Serotype_SD", "CheckM completeness", "CheckM contamination", "Collection Date",
          "Organism Infraspecific Names Strain", "Organism Name", "Assembly Release Date", "Assembly Stats Number of Contigs"]
STRAINS = [("K-12 MG1655", "Escherichia coli str. K-12 substr. MG1655", "2001-01-31", "1"), ("missing", "Escherichia coli", "2020-05-02", "80"), ("Ty2", "Salmonella enterica", "2021-01-01", "200"),
           ("CT18", "Salmonella enterica subsp. enterica serovar Typhi str. CT18", "2022-06-30", ""), ("", "Salmonella enterica", "", "40")]
ROWS = [
    ("GCA_000000001.1", "SAMN01", "PRJNA1", "Escherichia coli", "India", "wastewater", "wastewater", "Water", "O157:H7", "99", "0.5", "2019"),
    ("GCA_000000002.2", "SAMN02", "PRJNA1", "Escherichia coli", "India", "hospital wastewater", "wastewater", "Water", "", "99", "6", "2020"),
    ("GCA_000000003.1", "SAMEA3", "PRJEB2", "Salmonella enterica", "Bangladesh", "river water", "river water", "Water", "Typhi", "40", "1", "2020"),
    ("GCA_000000004.1", "SAMEA4", "PRJEB2", "Salmonella enterica", "Bangladesh", "blood", "blood", "Blood", "Typhi", "", "", ""),
    ("GCA_000000005.1", "SAMEA5", "PRJEB20", "Salmonella enterica", "Kenya", "", "", "", "", "95", "4.9", "2021"),
]


def write_table(path):
    with Path(path).open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(HEADER)
        writer.writerows([*row, *more] for row, more in zip(ROWS, STRAINS))


class SelectionTests(unittest.TestCase):
    def setUp(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        write_table(folder / "t.csv")
        report_explore.build(folder / "t.csv", folder / "explore")
        self.index = report_explore.load(folder / "explore")

    def chosen(self, args, listed=()):
        selection = report_explore.read_selection(MultiDict(args), self.index, "x" if listed else "", listed)
        return np.flatnonzero(report_explore.matching(self.index, selection)).tolist(), selection

    def test_two_values_of_one_field_accept_either(self):
        self.assertEqual(self.chosen([("f_country", "india"), ("f_country", "Kenya")])[0], [0, 1, 4])
        self.assertEqual(self.chosen([("f_country", "India"), ("f_country", "Kenya"), ("f_species", "Escherichia coli")])[0], [0, 1])
        self.assertEqual(self.chosen([("f_source", "blood"), ("f_source", "not given")])[0], [3, 4])

    def test_contains(self):
        self.assertEqual(self.chosen([("f_source", "~wastewater")])[0], [0, 1])
        self.assertEqual(self.chosen([("f_source", "~WATER river")])[0], [2])
        self.assertEqual(self.chosen([("f_source", "~")])[0], [])

    def test_a_word_stands_for_every_label_with_it(self):
        for typed, rows in (("wastewater", [0, 1]), ("Wastewater", [0, 1]), ("=wastewater", [0]), ("hospital wastewater", [1]), ("water", [2]), ("~water", [0, 1, 2]), ("waste", []), ("not given", [4]), ("=not given", [4])):
            self.assertEqual(self.chosen([("f_source", typed)])[0], rows, typed)
        self.assertEqual(self.chosen([("f_source", "=blood")])[1].filters["source"], ("blood",))  # No other label has the word, so no mark.
        self.assertEqual(self.chosen([("f_country", "=India")])[1].filters["country"], ("India",))

    def test_a_word_means_the_same_in_a_small_set(self):
        """A visitor's report: "wound" left out "wound/lesion swab" in all countries and found it in one."""
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        table = [["Assembly Accession", "Country", "Sample_Type_SD"], ["GCA_000000001.1", "India", "wound/lesion specimen"], ["GCA_000000002.1", "Bangladesh", "wound/lesion swab"],
                 ["GCA_000000003.1", "Bangladesh", "blood"], ["GCA_000000004.1", "Guinea", "wound/lesion specimen"], ["GCA_000000005.1", "Equatorial Guinea", "blood"]]
        indexes = {}
        for name, rows in {"all": table, "Bangladesh": [row for row in table if row[1] in {"Country", "Bangladesh"}]}.items():
            with (folder / f"{name}.csv").open("w", encoding="utf-8", newline="") as handle:
                csv.writer(handle).writerows(rows)
            report_explore.build(folder / f"{name}.csv", folder / name)
            indexes[name] = report_explore.load(folder / name)
        def found(name, *args):
            meaning = lambda key, text: {"wound": "wound/lesion specimen", "sore": "wound/lesion specimen"}.get(text, "")
            selection = report_explore.read_selection(MultiDict(args), indexes[name], meaning=meaning, everything=indexes["all"])
            return [bytes(indexes[name].accession[row]).decode()[:15] for row in np.flatnonzero(report_explore.matching(indexes[name], selection))]
        self.assertEqual(found("all", ("f_sample", "wound")), ["GCA_000000001.1", "GCA_000000002.1", "GCA_000000004.1"])
        for typed in ("wound", "=wound/lesion swab", "sore", "swab", "Wound/Lesion swab", "~woun", "blood", "!wound"):
            self.assertEqual(found("Bangladesh", ("f_sample", typed)), found("all", ("f_sample", typed), ("f_country", "Bangladesh")), typed)
        self.assertEqual(found("all", ("f_country", "Guinea")), ["GCA_000000004.1"])

    def test_brackets_and_non(self):
        index = report_explore.Index.__new__(report_explore.Index)
        index._exact, index._words = {}, {}
        index.labels = {"source": ["", "human clinical material", "human non-clinical material", "human material (clinical status not stated)", "clinical/host-associated material", "meat (type not stated)", "chicken meat"]}
        self.assertEqual(index.family("source", "clinical"), ["human clinical material", "clinical/host-associated material"])
        self.assertEqual(index.family("source", "non-clinical"), ["human non-clinical material"])
        self.assertEqual(index.family("source", "meat"), ["meat (type not stated)", "chicken meat"])
        self.assertEqual(index.family("source", "Meat (type not stated)"), ["meat (type not stated)"])

    def test_text_that_is_no_label_is_answered_with_labels(self):
        rows, selection = self.chosen([("f_source", "wat")])
        self.assertEqual(rows, [])
        [offer] = report_explore.suggestions(self.index, selection)
        self.assertEqual((sorted(label for label, _ in offer["labels"]), offer["genomes"]), (["hospital wastewater", "river water", "wastewater"], 3))
        self.assertEqual(report_explore.suggestions(self.index, self.chosen([("f_source", "~water"), ("f_country", "not given")])[1]), [])

    def test_group_serotype_and_quality(self):
        self.assertEqual(self.chosen([("f_group", "Water")])[0], [0, 1, 2])
        self.assertEqual(self.chosen([("f_serotype", "typhi")])[0], [2, 3])
        high, medium, low = report_explore.QUALITY_LABELS
        self.assertEqual([self.chosen([("f_quality", label)])[0] for label in (high, medium, low, "not given")], [[0, 4], [1], [2], [3]])

    def test_own_list_by_any_accession(self):
        rows, missing = report_explore.rows_of_list(self.index, ["GCF_000000001.9", "GCA_000000004", "SAMEA3", "PRJNA1", "PRJEB2", "GCA_999999999.1", "SAMN0"])
        self.assertEqual(rows.tolist(), [0, 1, 2, 3])
        self.assertEqual(missing, ["GCA_999999999.1", "SAMN0"])
        self.assertEqual(self.chosen([("f_country", "Bangladesh")], ["PRJEB2", "SAMN01"])[0], [2, 3])
        self.assertEqual(self.chosen([], ["SAMN0"])[0], [])

    def test_smaller_set_is_stable_and_even(self):
        for args in ([("take", "2")], [("take", "1"), ("per", "country")], [("take", "1"), ("per", "year")]):
            self.assertEqual(self.chosen(args)[0], self.chosen(args)[0])
        self.assertEqual(len(self.chosen([("take", "2")])[0]), 2)
        self.assertEqual(sorted(ROWS[row][4] for row in self.chosen([("take", "1"), ("per", "country")])[0]), ["Bangladesh", "India", "Kenya"])
        self.assertEqual(self.chosen([("take", "50")])[0], [0, 1, 2, 3, 4])
        self.assertEqual(self.chosen([("take", "3"), ("per", "password")])[1].per, "")

    def test_leaving_out(self):
        self.assertEqual(self.chosen([("f_country", "!india")])[0], [2, 3, 4])
        self.assertEqual(self.chosen([("f_country", "!India"), ("f_country", "!Kenya")])[0], [2, 3])
        self.assertEqual(self.chosen([("f_source", "~water"), ("f_source", "!=wastewater")])[0], [1, 2])
        self.assertEqual(self.chosen([("f_source", "~water"), ("f_source", "!wastewater")])[0], [2])
        self.assertEqual(self.chosen([("f_source", "!not given")])[0], [0, 1, 2, 3])

    def test_strain_release_and_contigs(self):
        self.assertEqual(self.chosen([("strain", "mg1655")])[0], [0])
        self.assertEqual(self.chosen([("strain", "MG1655 k-12")])[0], [0])
        self.assertEqual(self.chosen([("strain", "ct18")])[0], [3])
        self.assertEqual(self.chosen([("strain", "missing")])[0], [])
        self.assertEqual(self.chosen([("strain", ".*")])[0], [])
        self.assertEqual(self.chosen([("since", "2021-01-01")])[0], [2, 3])
        self.assertEqual(self.chosen([("since", "yesterday")])[0], [0, 1, 2, 3, 4])
        self.assertEqual(self.chosen([("contigs", "80")])[0], [0, 1, 4])

    def test_two_fields_at_once(self):
        rows, columns, table = report_explore.cross_counts(self.index, None, "country", "year")
        self.assertEqual((rows, columns), (["India", "Bangladesh", "Kenya"], ["2021", "2020", "2019", "not given"]))
        self.assertEqual(table.tolist(), [[0, 1, 1, 0], [0, 1, 0, 1], [1, 0, 0, 0]])
        for first, second in (("source", "country"), ("year", "sample")):
            _, _, table = report_explore.cross_counts(self.index, np.array([True, False, True, True, True]), first, second)
            self.assertEqual(int(table.sum()), 4)

    def test_address_keeps_everything(self):
        args = [("f_country", "India"), ("f_country", "Kenya"), ("take", "2"), ("per", "country"), ("from", "2019")]
        query = self.chosen(args)[1].query()
        self.assertEqual((query["f_country"], query["take"], query["per"], query["from"]), (["India", "Kenya"], 2, "country", 2019))


class PageTests(unittest.TestCase):
    def setUp(self):
        self.client = self.enterContext(isolated_initialized_app_client())
        self.enterContext(patch.dict(app.app.config, TESTING=True))
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        write_table(folder / "t.csv")
        report_explore.build(folder / "t.csv", folder / "explore")
        record = {"folder": "0" * 24, "snapshot_id": "20261221T180038Z_genbank_bacteria_root"}
        self.enterContext(patch.object(app, "all_genomes", return_value=(record, folder / "t.csv", report_explore.load(folder / "explore"))))
        self.enterContext(patch.object(app, "genome_lists_folder", return_value=folder / "lists"))
        self.lists = folder / "lists"

    def post(self, text):
        self.client.get("/explore")
        with self.client.session_transaction() as session:
            token = session["_csrf_token"]
        return self.client.post("/explore/list", data={"accessions": text, "_csrf_token": token})

    def test_pasted_list_works_like_a_filter(self):
        answer = self.post("name\tacc\nx\tGCF_000000001.1\ny\tSAMEA4,PRJEB20; GCA_123456789.1")
        self.assertEqual(answer.status_code, 302)
        address = answer.headers["Location"].split("#")[0]
        page = self.client.get(address).data.decode()
        self.assertIn("3 of 5 genomes", page)
        self.assertIn("1 of your 4 entries are not in our data: GCA_123456789.1", page)
        table = self.client.get(address.replace("/explore?", "/explore/download?") + "&columns=accessions").data.decode()
        self.assertEqual(table.split(), ["GCA_000000001.1", "GCA_000000004.1", "GCA_000000005.1"])

    def test_counts_cross_table_and_methods_text(self):
        rows = self.client.get("/explore/download?columns=counts&by=country").data.decode().splitlines()
        self.assertEqual(rows, ["Country,Genomes", "India,2", "Bangladesh,2", "Kenya,1"])
        rows = self.client.get("/explore/download?columns=counts&by=country&with=group&f_country=!Kenya").data.decode().splitlines()
        self.assertEqual(rows, ["Country / Sample group,Water,Blood,All", "India,2,0,2", "Bangladesh,1,1,2"])
        page = self.client.get("/explore?by=country&with=group&f_country=!Kenya&since=2020-01-01").data.decode()
        self.assertIn("cross-table", page)
        self.assertIn("Country: not Kenya", page)
        self.assertRegex(page, r"3 genome assemblies of all bacteria were selected with FetchM Web .*Country: not Kenya; Released: 1 January 2020 or later")

    def test_empty_unknown_and_old_lists(self):
        self.assertIn("/explore#my-list", self.post("nothing here").headers["Location"])
        for name in ("0" * 20, "../../etc/passwd", "GCA_"):
            self.assertEqual(self.client.get("/explore", query_string={"list": name}).status_code, 410)
        many = " ".join(f"GCA_{number:09d}.1" for number in range(1, 40))
        address = self.post(many).headers["Location"].split("#")[0]
        [kept] = self.lists.glob("*.txt")
        os.utime(kept, (0, 0))
        self.post(many + " GCA_000000777.1")
        self.assertEqual(self.client.get(address).status_code, 410)

    def test_tables_leave_room_for_pages(self):
        with patch.object(app, "_table_places", app.threading.BoundedSemaphore(1)):
            first = self.client.get("/explore/download?f_country=India&columns=standardized")
            self.assertEqual(first.status_code, 200)
            with patch.object(app, "_table_places", app.threading.BoundedSemaphore(1)) as places:
                places.acquire()
                busy = self.client.get("/explore/download?f_country=India")
                self.assertEqual((busy.status_code, busy.headers["Retry-After"]), (503, "60"))
                self.assertEqual(self.client.get("/explore").status_code, 200)
                places.release()
                for _ in range(3):
                    with self.client.get("/explore/download?f_country=India") as answer:
                        self.assertEqual(answer.status_code, 200)

    def test_page_offers_labels_and_keeps_two_values(self):
        page = self.client.get("/explore?f_source=wat").data.decode()
        self.assertIn("Accept all 3", page)
        self.assertIn("f_source=~wat", page)
        page = self.client.get("/explore?f_source=wastewater&by=source").data.decode()
        self.assertIn("2 of 5 genomes", page)
        self.assertIn("“wastewater” takes in these 2 labels of isolation source", page)
        self.assertIn("f_source=%3Dwastewater", page.replace("f_source==", "f_source=%3D"))
        self.assertRegex(page, r"Isolation source: wastewater \(labels: (?:hospital wastewater, wastewater|wastewater, hospital wastewater)\)")
        page = self.client.get("/explore?f_source==wastewater").data.decode()
        self.assertIn("1 of 5 genomes", page)
        self.assertIn("only “wastewater”", page)
        self.assertIn("with “water” inside another word", self.client.get("/explore?f_source=water").data.decode())
        page = self.client.get("/explore?f_country=India&f_country=Kenya&f_source=%3Cb%3E").data.decode()
        self.assertEqual(page.count('class="chosen-value"'), 3)
        self.assertNotIn("<b></", page)
        self.assertNotIn('value="<b>"', page)


class EverydayWordTests(PageTests):
    def test_everyday_words_become_labels(self):
        for field, word, label in (("country", "UK", "United Kingdom"), ("country", "usa", "United States"), ("country", "Holland", "Netherlands"), ("host", "cow", "Bos taurus"),
                                   ("sample", "csf", "cerebrospinal fluid"), ("disease", "UTI", "urinary tract infection"), ("genome_type", "MAG", "metagenome-assembled genome"), ("serotype", "x", "")):
            self.assertEqual(app.typed_meaning(field, word), label, word)

    def test_the_page_says_how_a_word_was_read(self):
        with patch.object(app, "typed_meaning", side_effect=lambda field, text: {"desh": "Bangladesh"}.get(text, "")):
            page = self.client.get("/explore?f_country=desh").data.decode()
            self.assertIn("2 of 5 genomes", page)
            self.assertIn("which our labels call <strong>Bangladesh</strong>", page)
            self.assertEqual(self.client.get("/explore/download?f_country=desh&columns=accessions").data.decode().split(), ["GCA_000000003.1", "GCA_000000004.1"])

    def test_short_lists_stand_in_the_address(self):
        self.assertIn("2 of 5 genomes", self.client.get("/explore?list=PRJEB2").data.decode())
        self.assertIn("list=GCA_000000001.1", self.post("GCA_000000001.1").headers["Location"])
        self.assertFalse(self.lists.exists())

    def test_search_finds_serotypes_samples_and_projects(self):
        with app.app.test_request_context():
            [typhi] = app.other_search_results("typhi")
            [project] = app.other_search_results("prjna1")
            self.assertEqual((typhi["genome_count"], typhi["metadata_url"]), (2, "/explore?f_serotype=Typhi#genomes"))
            self.assertEqual((project["genome_count"], project["note"], project["rank_label"]), (2, "Escherichia coli", "BioProject"))
            self.assertEqual(app.other_search_results("SAMN999999"), [])
            with patch.object(app, "latest_canonical_snapshot", return_value={"snapshot_id": "s", "release_state": "x"}), patch.object(app.taxon_search, "taxon_list") as taxa:
                taxa.return_value.search.return_value = []
                [strain] = app.canonical_search_results("MG1655")
                self.assertEqual((strain["genome_count"], strain["metadata_url"]), (1, "/explore?strain=MG1655#genomes"))

    def test_the_search_is_ready_before_the_first_visitor(self):
        rows = [("Salmonella", "genus", 3)]
        with patch.object(app, "latest_canonical_snapshot", return_value={"snapshot_id": "ready", "release_state": "x"}), patch.object(app, "canonical_taxon_rows", return_value=rows) as read, patch.object(app.taxon_search, "_cached", None):
            app.prepare_search()
            app.prepare_search()
            self.assertEqual(read.call_count, 1)
            with app.app.test_request_context():
                self.assertEqual([item["species_name"] for item in app.canonical_search_results("Salmonella")], ["Salmonella"])
            self.assertEqual(read.call_count, 1)

    def test_a_failure_does_not_stop_the_preparation(self):
        class Stop(Exception):
            pass
        with patch.object(app, "prepare_search", side_effect=[RuntimeError("database is starting"), None]) as prepare, patch.object(app.time, "sleep", side_effect=[None, Stop]), self.assertLogs(app.app.logger, "WARNING"):
            with self.assertRaises(Stop):
                app.keep_search_ready()
        self.assertEqual(prepare.call_count, 2)


class SerotypeTests(unittest.TestCase):
    def test_from_the_organism_name(self):
        for name, value in {
            "Salmonella enterica subsp. enterica serovar Typhimurium str. LT2": "Typhimurium",
            "Salmonella enterica subsp. enterica serovar 4,[5],12:i:- str. 08-1736": "4,[5],12:i:-",
            "Salmonella enterica subsp. enterica serovar 1,4,[5],12:i:-": "4,[5],12:i:-",
            "Salmonella enterica subsp. enterica serovar Paratyphi B var. L(+) tartrate +": "Paratyphi B var. Java",
            "Escherichia coli O157:H7 str. Sakai": "O157:H7", "Escherichia coli": "", "Listeria monocytogenes serotype 4b str. F2365": "4b",
        }.items():
            self.assertEqual(serotype_of(name)[0], value, name)
        self.assertEqual(serotype_of("Salmonella enterica subsp. enterica serovar Typhi", "Salmonella enterica", "Paratyphi A"), ("Typhi", "organism name"))

    def test_from_the_submitted_text(self):
        cases = [
            ("Salmonella enterica", "Salmonella enterica subsp. enterica serovar Infantis", "Infantis"), ("Salmonella enterica", "typhimurium", "Typhimurium"), ("Salmonella enterica", "Saint-paul", "Saintpaul"),
            ("Salmonella enterica", "I 4,[5],12:i:-", "4,[5],12:i:-"), ("Salmonella enterica", "Salmonella Typhimurium - monophasic", "4,[5],12:i:-"), ("Salmonella enterica", "S. Typhimurium", "Typhimurium"),
            ("Salmonella enterica", "IIIb 61:k:1,5,7", "61:k:1,5,7"), ("Salmonella enterica", "Derby|Agona", ""), ("Salmonella enterica", "missing", ""), ("Salmonella enterica", "Serotype pending", ""),
            ("Salmonella enterica", "Salmonella enterica", ""), ("Escherichia coli", "O 26:H11", "O26:H11"), ("Escherichia coli", "E. coli O103:H2", "O103:H2"), ("Escherichia coli", "O157:[H7]", "O157:H7"),
            ("Escherichia coli", "E. coli O111:NM", "O111:H-"), ("Escherichia coli", "Escherichia coli", ""), ("Escherichia coli", ":H16", ""), ("Escherichia coli", "O118/O151:H2", ""),
            ("Shigella flexneri", "S. flexneri 2a", "2a"), ("Shigella flexneri", "2A", "2a"), ("Shigella sonnei", "Shigella sonnei", ""), ("Listeria monocytogenes", "Serotype 1/2a", "1/2a"),
            ("Listeria monocytogenes", "1/2a, 3a", "1/2a/3a"), ("Listeria monocytogenes", "4b,4d,4e", "4b/4d/4e"), ("Streptococcus pneumoniae", "19A", "19A"), ("Streptococcus pyogenes", "Emm28", ""),
            ("Staphylococcus aureus", "Spa t008", ""), ("Vibrio parahaemolyticus", "O3:K6", "O3:K6"), ("Vibrio cholerae", "O1", "O1"), ("Neisseria meningitidis", "Serogroup B", "B"), ("Klebsiella pneumoniae", "KL64", "KL64"),
        ]
        for species, text, value in cases:
            self.assertEqual(serotype_of(species, species, text)[0], value, (species, text))

    def test_submitted_field(self):
        details = submitted_details({"attributes": [{"name": "serovar", "value": "missing"}, {"name": "serotype", "value": "O26:H11"}]})
        self.assertEqual(details["Submitted Serotype"], "O26:H11")


class TaxonomyTests(unittest.TestCase):
    NAMES = [(28901, "Salmonella enterica", "scientific name"), (440524, "Salmonella enterica subsp. enterica serovar 4,[5],12:i:-", "scientific name"), (382, "Ensifer meliloti", "scientific name"),
             (382, "Sinorhizobium meliloti (Dangeard 1926) De Lajudie et al. 1994", "synonym"), (1, "Morganella", "scientific name"), (2, "Morganella", "scientific name"), (3, "germ", "common name")]

    def test_exact_name_gives_the_number_back(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (folder / "names.dmp").write_text("".join(f"{number}\t|\t{name}\t|\t\t|\t{kind}\t|\n" for number, name, kind in self.NAMES), encoding="utf-8")
        wanted = ["Salmonella enterica", "Salmonella enterica subsp. enterica serovar 4,[5],12:i:-", "Sinorhizobium meliloti", "Morganella", "germ", "Nothing here"]
        self.assertEqual(taxonomy_files.ids_by_name(wanted, folder), {wanted[0]: [28901], wanted[1]: [440524], wanted[2]: [382], wanted[3]: [1, 2]})

    def test_only_one_bacterium_is_accepted(self):
        def row(domain):
            return {"lineage_text": domain, "domain_name": domain, "species_name": "x"}
        table = {1: row("Eukaryota"), 2: row("Bacteria"), 3: row("Bacteria"), 4: row("Bacteria"), 9: {**row(""), "lineage_text": ""}}
        with patch.object(store, "run_taxonkit_taxonomy_lineages", side_effect=lambda ids: {i: table[i] for i in ids if i in table}), \
                patch.object(taxonomy_files, "ids_by_name", return_value={"A": [1, 2], "B": [3, 4], "C": [3]}) as names:
            found, by_name = store.lineages_with_names([3, 9], [("A", None), ("B", None), ("C", 9), ("D", 3)])
        self.assertEqual(names.call_args.args[0], {"A", "B", "C"})
        self.assertEqual(by_name, {"A": 2, "C": 3})
        self.assertNotIn(9, found)

    def test_a_serovar_is_never_a_species(self):
        for name in ("Salmonella enterica subsp. enterica serovar 4,[5],12:i:-", "Salmonella enterica subsp. diarizonae serovar 61:k:1,5,(7)", "Xanthomonas citri pv. citri (A)"):
            self.assertEqual(store.canonical_partition_from_organism_name(name)["species_label"], " ".join(name.split()[:2]))
        for name in ("Escherichia sp. [X]", "uncultured Alistipes sp.", "Candidatus Ruthia (x)"):
            self.assertEqual(store.canonical_partition_from_organism_name(name)["species_label"], name)

    def test_failed_download_keeps_the_present_files(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        with patch.dict(os.environ, FETCHM_WEBAPP_GENOME_TAXONOMY_DIR=str(folder / "own"), FETCHM_WEBAPP_TAXONKIT_DATA_DIR=str(folder)), \
                patch("urllib.request.urlopen", side_effect=OSError("offline")), self.assertLogs(level="ERROR"):
            self.assertEqual(taxonomy_files.refresh(), folder)

    def test_download_is_checked_and_put_in_place(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        pack = io.BytesIO()
        with tarfile.open(fileobj=pack, mode="w:gz") as archive:
            for name in taxonomy_files.FILES:
                info = tarfile.TarInfo(name)
                info.size = 1
                archive.addfile(info, io.BytesIO(b"x"))
        import hashlib
        sums = [hashlib.md5(pack.getvalue()).hexdigest(), "0" * 32]

        class Answer(io.BytesIO):
            pass

        for expected, works in ((sums[1], False), (sums[0], True)):
            answers = [Answer(pack.getvalue()), Answer(f"{expected}  taxdump.tar.gz".encode())]
            with patch.dict(os.environ, FETCHM_WEBAPP_GENOME_TAXONOMY_DIR=str(folder / "own"), FETCHM_WEBAPP_TAXONKIT_DATA_DIR=str(folder)), \
                    patch("urllib.request.urlopen", side_effect=answers):
                if works:
                    self.assertEqual(taxonomy_files.refresh(), folder / "own")
                else:
                    with self.assertLogs(level="ERROR"):
                        self.assertEqual(taxonomy_files.refresh(), folder)


class DateAndChartTests(unittest.TestCase):
    def test_a_long_range_has_no_year(self):
        cases = {"1900/2015": ("absent", "1900/2015", "range"), "2013/2015": ("2013", "2013/2015", "range"), "2015-03-01/2016-02": ("2015", "2015/2016", "range"),
                 "2015-03-01/2015-04-02": ("2015", "2015", "year"), "2015": ("2015", "2015", "year"), "1900": ("1900", "1900", "year")}
        for text, expected in cases.items():
            row, _ = app.normalize_managed_metadata_row({"Assembly Accession": "GCA_1", "Collection Date": text, "Submitted Collection Date": text}, force_standardization=True)
            self.assertEqual((row["Collection Date"], row["Collection_Date_SD"], row["Collection_Date_Precision"]), expected, text)

    def test_update_tool_agrees_with_the_rules(self):
        from tools.update_dates_and_serotypes import date_changes
        row = {"Submitted Collection Date": "1900/2015", "Collection Date": "1900", "Collection_Date_SD": "1900", "Collection_Date_Precision": "year", "Collection_Date_Recovery_Status": "trusted_primary"}
        self.assertEqual(date_changes(row), {
            "Collection Date": "absent", "Collection_Date_SD": "1900/2015", "Collection_Date_Precision": "range", "Collection_Date_Recovery_Status": "absent"})
        self.assertEqual(date_changes({**row, "Submitted Collection Date": "2015"}), {})
        self.assertEqual(date_changes({**row, **date_changes(row)}), {})

    def test_one_broken_assembly_does_not_flatten_the_chart(self):
        import report_charts
        values = np.concatenate([np.random.default_rng(1).normal(4.8e6, 1e5, 5000), [2166, 153_720_000]])
        figure = report_charts.core_histogram(values, title="t", x_title="x", color="#000")
        self.assertEqual(sum(sum(bar.y) for bar in figure.data), 5002)
        self.assertLess(max(figure.data[0].x), 6e6)
        self.assertGreater(sum(count > 0 for count in figure.data[0].y), 8)
        few = report_charts.core_histogram([1, 2, 900], title="t", x_title="x", color="#000")
        self.assertEqual(len(few.data), 1)

    def test_named_species(self):
        for name in ("Salmonella enterica", "Candidatus Pelagibacter ubique", "Rhodococcus (subgen. Prescottella) equi", "Escherichia coli"):
            self.assertTrue(app.is_named_species(name), name)
        for name in ("Salmonella sp. NW11", "uncultured Alistipes sp.", "Lachnospiraceae bacterium", "Prevotella sp.", "Bacteroidota bacterium CRBC_G3130", "uncultured bacterium"):
            self.assertFalse(app.is_named_species(name), name)

    def test_words_written_apart_find_the_joined_label(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        write_table(folder / "t.csv")
        report_explore.build(folder / "t.csv", folder / "explore")
        self.assertEqual(sorted(report_explore.load(folder / "explore").containing("source", "waste water")), ["hospital wastewater", "wastewater"])


if __name__ == "__main__":
    unittest.main()
