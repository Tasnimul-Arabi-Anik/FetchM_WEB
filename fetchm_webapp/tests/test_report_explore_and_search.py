"""The Explore tab, the taxon search, the written summary, the column guide and the error pages."""

import csv
import tempfile
import unittest
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import pandas as pd

import app
import column_guide
import report_charts
import report_explore
import report_facts
from taxon_search import TaxonList, read_other_names
from test_country_analysis import BASE, COUNTRIES, DOWNLOAD, SNAPSHOT, write_fixture
from test_metadata_standardization_regressions import isolated_initialized_app_client

ROWS = [
    # accession, country, host, sample, date
    ("GCA_1.1", "France", "Homo sapiens", "blood", "2010-05-01"),
    ("GCA_2.1", "France", "Bos taurus", "milk", "2012"),
    ("GCA_3.1", "Kenya", "Homo sapiens", "", "unknown"),
    ("GCA_4.1", "", "", "blood", "2015/2016"),
    ("GCA_5.1", "absent", "Homo sapiens", "blood", ""),
]


class ExploreTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.table = self.folder / "table.csv"
        with self.table.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(["Assembly Accession", "Country", "Host_SD", "Sample_Type_SD", "Collection Date", "Note"])
            for row in ROWS:
                writer.writerow([*row, 'a note, with "quotes"\nand a second line'])

    def index(self, chunk=report_explore.CHUNK):
        with patch.object(report_explore, "CHUNK", chunk):
            report_explore.build(self.table, self.folder / f"explore{chunk}")
        return report_explore.load(self.folder / f"explore{chunk}")

    def chosen(self, index, **args):
        selection = report_explore.read_selection(args, index)
        return report_explore.answer(index, selection)

    def test_counts_do_not_depend_on_the_chunk_size(self):
        for chunk in (1, 2, 1000):
            index = self.index(chunk)
            self.assertEqual(index.total, 5)
            self.assertEqual(index.counts("host"), [("Homo sapiens", 3), ("Bos taurus", 1), ("not given", 1)])
            self.assertEqual(index.counts("country"), [("France", 2), ("Kenya", 1), ("not given", 2)])

    def test_filters_combine_and_ignore_capitals(self):
        index = self.index()
        self.assertEqual([row["accession"] for row in self.chosen(index, f_host="homo SAPIENS", f_sample="blood")["rows"]], ["GCA_1.1", "GCA_5.1"])
        self.assertEqual([row["accession"] for row in self.chosen(index, f_country="not given")["rows"]], ["GCA_4.1", "GCA_5.1"])
        self.assertEqual(self.chosen(index, f_host="unicorn")["matched"], 0)

    def test_years(self):
        index = self.index()
        self.assertEqual([row["accession"] for row in self.chosen(index, **{"from": "2011", "to": "2015"})["rows"]], ["GCA_2.1", "GCA_4.1"])
        self.assertEqual([row["accession"] for row in self.chosen(index, to="2010")["rows"]], ["GCA_1.1"])  # A genome without a year is not "before 2010".
        self.assertEqual(self.chosen(index, by="year")["counts"], [("2015", 1), ("2012", 1), ("2010", 1), ("not given", 2)])

    def test_unusable_addresses_show_everything(self):
        index = self.index()
        for args in ({"from": "abc", "page": "-3"}, {"by": "password", "page": "999999999999"}, {"f_unknown": "x"}):
            self.assertEqual(self.chosen(index, **args)["matched"], 5)
        self.assertEqual(self.chosen(index, page="50")["page"], 1)

    def test_filtered_download_holds_exactly_the_chosen_rows(self):
        index = self.index()
        mask = report_explore.matching(index, report_explore.read_selection({"f_host": "Homo sapiens"}, index))
        rows = list(csv.reader(StringIO("".join(report_explore.filtered_lines(self.table, mask, ["Country", "Assembly Accession"])))))
        self.assertEqual(rows, [["Assembly Accession", "Country"], ["GCA_1.1", "France"], ["GCA_3.1", "Kenya"], ["GCA_5.1", "absent"]] if rows[0][0] == "Assembly Accession" else [["Country", "Assembly Accession"], ["France", "GCA_1.1"], ["Kenya", "GCA_3.1"], ["absent", "GCA_5.1"]])
        whole = list(csv.reader(StringIO("".join(report_explore.filtered_lines(self.table, None, None)))))
        with self.table.open(encoding="utf-8", newline="") as handle:
            self.assertEqual(whole, list(csv.reader(handle)))

    def test_unfinished_folder_is_not_used(self):
        self.assertIsNone(report_explore.load(self.folder / "nothing"))


class ExplorePageTests(unittest.TestCase):
    def setUp(self):
        self.client = self.enterContext(isolated_initialized_app_client())
        self.enterContext(patch.object(app, "latest_canonical_snapshot", return_value=SNAPSHOT))
        self.enterContext(patch.object(app, "canonical_taxon_count", return_value=len(COUNTRIES)))
        self.enterContext(patch.object(app, "write_canonical_metadata_csv", side_effect=write_fixture))
        self.enterContext(patch.dict(app.app.config, TESTING=True))

    def table(self, address):
        with self.client.get(address) as answer:
            self.assertEqual(answer.status_code, 200)
            return list(csv.DictReader(StringIO(answer.data.decode())))

    def test_page_count_and_download_agree(self):
        page = self.client.get(BASE + "/explore?f_country=Bangladesh").data.decode()
        self.assertIn("2 of 6 genomes", page)
        rows = self.table(DOWNLOAD + "?f_country=Bangladesh")
        self.assertEqual([row["Country"] for row in rows], ["Bangladesh"] * 2)
        self.assertEqual(len(rows[0]), len(app.CANONICAL_METADATA_CSV_COLUMNS))

    def test_short_download_has_only_standardized_columns(self):
        self.client.get(BASE)
        rows = self.table(DOWNLOAD + "?columns=standardized")
        self.assertEqual(len(rows), 6)
        self.assertEqual(list(rows[0]), column_guide.standardized_columns(app.CANONICAL_METADATA_CSV_COLUMNS))
        self.assertNotIn("Isolation Source", rows[0])
        self.assertIn("Host_SD", rows[0])

    def test_typed_text_is_escaped(self):
        page = self.client.get(BASE + "/explore?f_host=%3Cscript%3Ealert(1)%3C/script%3E").data.decode()
        self.assertNotIn("<script>alert(1)", page)
        self.assertIn("0 of 6 genomes", page)

    def test_standardized_view_comes_first(self):
        page = self.client.get(BASE + "/environment").data.decode()
        self.assertIn('data-figure="source_raw_bar"', page)
        self.assertIn("As submitted", page)

    def test_summary_text(self):
        page = self.client.get(BASE).data.decode()
        self.assertIn("At a glance", page)
        self.assertIn("name a country", page)

    def test_error_pages(self):
        answer = self.client.get("/no-such-page")
        self.assertEqual(answer.status_code, 404)
        self.assertIn(b"Page not found", answer.data)

    def test_columns_page_names_every_column(self):
        page = self.client.get("/columns").data.decode()
        for column in app.CANONICAL_METADATA_CSV_COLUMNS:
            self.assertIn(str(app.escape(column)) if hasattr(app, "escape") else column.replace("&", "&amp;"), page)


class ColumnGuideTests(unittest.TestCase):
    def test_every_column_is_described_once(self):
        self.assertEqual(set(app.CANONICAL_METADATA_CSV_COLUMNS) - set(column_guide.COLUMN_GUIDE), set())

    def test_short_version_keeps_every_label_and_no_submitted_text(self):
        short = column_guide.standardized_columns(app.CANONICAL_METADATA_CSV_COLUMNS)
        for column in ("Host_SD", "Isolation_Source_SD", "Sample_Type_SD", "Country", "Source_Category_SD", "Assembly Accession"):
            self.assertIn(column, short)
        self.assertFalse([column for column in short if column_guide.COLUMN_GUIDE[column].kind == "submitted"])


class TaxonSearchTests(unittest.TestCase):
    taxa = TaxonList(
        [("Escherichia", "genus", 445), ("Escherichia coli", "species", 443), ("Escherichia sp.", "species", 5), ("Entomospira culicis", "species", 1), ("Salmonella", "genus", 651),
         ("Salmonella enterica", "species", 640), ("Clostridioides difficile", "species", 33), ("Bacillota", "phylum", 900)],
        {"Clostridium difficile": "Clostridioides difficile", "Firmicutes": "Bacillota", "Gone species": "Not in the list"},
    )

    def first(self, query):
        hits = self.taxa.search(query)
        return (hits[0].taxon.name, hits[0].note) if hits else None

    def test_names_people_type(self):
        for query, name in (("salmonella", "Salmonella"), ("SALMONELLA enterica", "Salmonella enterica"), ("e. coli", "Escherichia coli"), ("E coli", "Escherichia coli"), ("enterica", "Salmonella enterica")):
            self.assertEqual(self.first(query)[0], name)

    def test_earlier_names_say_so(self):
        self.assertEqual(self.first("Clostridium difficile"), ("Clostridioides difficile", "Also known as Clostridium difficile"))
        self.assertEqual(self.first("firmicutes")[0], "Bacillota")

    def test_typing_mistake(self):
        self.assertEqual(self.first("salmonela"), ("Salmonella", "Similar name"))

    def test_nothing_found(self):
        for query in ("", "x", "zzzzzzzz", "Gone species"):
            self.assertIsNone(self.first(query))

    def test_name_file(self):
        names = read_other_names(Path(app.__file__).with_name("standardization") / "taxon_synonyms.csv")
        self.assertGreater(len(names), 10_000)
        self.assertEqual(names["Clostridium difficile"], "Clostridioides difficile")
        self.assertFalse([old for old, new in names.items() if old == new])


class SummaryAndChartTests(unittest.TestCase):
    def frame(self):
        return pd.DataFrame({
            "Country": ["France", "France", "Singapore", ""], "Host_SD": ["Homo sapiens"] * 3 + ["absent"], "Source_Category_SD": ["Host type not stated"] * 3 + ["Human"],
            "Collection Date": ["2001", "2003-04", "", "unknown"], "Assembly Stats Total Sequence Length": ["4000000", "4200000", "900000", ""],
        })

    def facts(self, **options):
        return {fact["label"]: fact["text"] for fact in report_facts.build_key_facts(self.frame(), "species", **options)}

    def test_facts(self):
        facts = self.facts()
        self.assertIn("3 genomes (75.0%) name a country. Most common: France (2, 50.0%) and Singapore (1, 25.0%).", facts["Place"])
        self.assertIn("from 2001 to 2003", facts["Time"])
        # "Not stated" is no answer to "most common".
        self.assertIn("Most common: Human (1, 25.0%)", facts["Source"])
        self.assertNotIn("Place", self.facts(country="France"))
        self.assertEqual(report_facts.build_key_facts(self.frame().head(0), "species"), [])

    def test_small_places_are_dots_and_no_place_is_lost(self):
        figure = report_charts.country_map([("France", 100), ("Singapore", 7), ("Eswatini", 1)], title="")
        self.assertEqual(list(figure.data[0].locations), ["France", "Swaziland"])
        self.assertEqual([list(item) for item in figure.data[0].customdata], [["France", 100], ["Eswatini", 1]])
        self.assertEqual([list(item) for item in figure.data[1].customdata], [["Singapore", 7]])

    def test_long_tail_keeps_every_genome(self):
        values = [1] * 50 + list(range(1, 200)) + [90_000]
        figure = report_charts.long_tail_histogram(values, title="", x_title="Contigs", color="#000")
        self.assertEqual(sum(sum(bar.y) for bar in figure.data), len(values))

    def test_note_grammar(self):
        self.assertEqual(report_charts.note(1, 4, 1, 1, "isolation source"), "1 of 4 genomes (25.0%) have an isolation source.")
        self.assertIn("have a host.", report_charts.note(1, 4, 1, 1, "host"))


if __name__ == "__main__":
    unittest.main()
