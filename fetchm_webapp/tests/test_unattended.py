"""The refresh looks after itself: repeats, messages, housekeeping, and reading older records again."""

from __future__ import annotations

import gzip
import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import app
import dataset_production_store as store
import housekeeping
import refresh_watch
from tools import reread_records

T = datetime(2027, 1, 4, 18, tzinfo=timezone.utc)
H = timedelta(hours=1)


def state(*stages, inventory="completed", tries=1, **changes):
    return {"snapshot_id": "20270104T180000Z_genbank_bacteria_root", "automatic": True, "active": False, "published": False, "publish_wanted": True, "tries": tries, "requested_at": T,
            "inventory": {"status": inventory, "finished_at": T + 2 * H, "error": "REST page request attempt 5/5 failed: 500 Server Error for url: https://api/x"},
            "stages": [{"stage": name, "status": status, "finished_at": T + (3 + number) * H, "error": "Metadata response missing 1 requested accessions."} for number, (name, status) in enumerate(stages)], **changes}


class NextStepTests(unittest.TestCase):
    def test_a_failed_list_is_started_again_three_times(self):
        for tries, hours in ((1, 3), (2, 24), (3, 24)):
            self.assertEqual(refresh_watch.next_step(state(inventory="failed", tries=tries)), ("new", "inventory", T + (2 + hours) * H))
        self.assertIsNone(refresh_watch.next_step(state(inventory="failed", tries=4)))

    def test_a_failed_step_is_repeated_once_and_then_needs_a_new_list(self):
        self.assertEqual(refresh_watch.next_step(state(("metadata_seed", "completed"), ("metadata_fetch", "failed"))), ("same", "metadata_fetch", T + 6 * H))
        again = refresh_watch.next_step(state(("metadata_seed", "completed"), ("metadata_fetch", "failed"), ("metadata_fetch", "failed")))
        self.assertEqual(again[:2], ("new", "inventory"))

    def test_a_refresh_between_two_steps_goes_on(self):
        self.assertEqual(refresh_watch.next_step(state())[:2], ("follow", "inventory"))
        self.assertEqual(refresh_watch.next_step(state(("metadata_seed", "completed")))[:2], ("follow", "metadata_seed"))
        self.assertEqual(refresh_watch.next_step(state(("metadata_seed", "completed"), ("partitions", "completed")))[:2], ("publish", "publish"))

    def test_nothing_is_done_to_a_running_published_or_manual_refresh(self):
        for change in ({"active": True}, {"published": True}, {"automatic": False}):
            self.assertIsNone(refresh_watch.next_step(state(inventory="failed", **change)))
        self.assertIsNone(refresh_watch.next_step(None))
        self.assertIsNone(refresh_watch.next_step(state(("partitions", "completed"), publish_wanted=False)))

    def test_the_message_says_what_happened_and_what_follows(self):
        text = refresh_watch.refresh_problem(state(inventory="failed"), T + 3 * H, None)
        self.assertIn("stopped while reading the list of genomes from NCBI", text)
        self.assertIn("500 Server Error.", text)
        self.assertNotIn("https://", text)
        self.assertIn("starts again from a new list at 4 January 2027, 23:00 UTC", text)
        self.assertIn("next try is the ordinary one", refresh_watch.refresh_problem(state(inventory="failed", tries=4), T, T + 336 * H))
        self.assertEqual(refresh_watch.refresh_problem(state(active=True), T + 5 * H, None), "")
        self.assertIn("running for more than 12 hours", refresh_watch.refresh_problem(state(active=True), T + 13 * H, None))
        done = state(("partitions", "completed"), published=True)
        self.assertEqual(refresh_watch.refresh_problem(done, T + 300 * H, T + 336 * H), "")
        self.assertIn("has not started", refresh_watch.refresh_problem(done, T + 343 * H, T + 336 * H))
        self.assertIn("did not pass the checks", refresh_watch.refresh_problem(state(("partitions", "completed")), T + 10 * H, None))
        self.assertIn("the next step does not start", refresh_watch.refresh_problem(state(("metadata_seed", "completed")), T + 10 * H, None))


class AlertTests(unittest.TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(tempfile.TemporaryDirectory())) / "open.json"
        self.sent = []

    def update(self, problems, now):
        return refresh_watch.AlertBook(self.path).update(problems, now, lambda subject, lines: self.sent.append((subject, lines[0])))

    def test_one_message_then_a_reminder_then_the_all_clear(self):
        for hours in (0, 1, 24, 71):
            self.update({"backup": "The backup failed."}, T + hours * H)
        self.assertEqual(len(self.sent), 1)
        self.update({"backup": "The backup failed."}, T + 73 * H)
        self.assertEqual(self.sent[-1][0], "FetchM: still not solved")
        self.update({}, T + 80 * H)
        self.assertEqual(self.sent[-1], ("FetchM: solved", "This is over: The backup failed."))
        self.update({}, T + 81 * H)
        self.assertEqual(len(self.sent), 3)

    def test_a_message_that_could_not_be_sent_is_tried_again(self):
        def broken(*_):
            raise OSError("no mail server")
        with self.assertRaises(OSError):
            refresh_watch.AlertBook(self.path).update({"disk": "Full."}, T, broken)
        self.assertEqual(self.update({"disk": "Full."}, T + H), ["disk"])

    def test_problems_of_backup_and_disk(self):
        usage = SimpleNamespace(free=5 * 1024**3)
        with app.app.app_context(), patch.object(app, "backup_status", return_value={"day": "25 December 2026", "size": "", "warning": True, "failed": "1 January 2027"}), patch.object(app.shutil, "disk_usage", return_value=usage), \
                patch.object(app, "get_setting", side_effect=lambda key, default="", db=None: default):
            problems = app.present_problems(None, T)
        self.assertEqual(set(problems), {"backup", "disk"})
        self.assertIn("failed on 1 January 2027. The last good one is from 25 December 2026", problems["backup"])

    def test_addresses(self):
        with patch.object(app, "get_setting", return_value="a@b.org, bad;c@d.edu"):
            self.assertEqual(app.alert_addresses(), ["a@b.org", "c@d.edu"])

    def test_the_button_for_a_test_message(self):
        sent, saved = [], {"alert_emails": "a@b.org"}
        app.app.config["TESTING"] = True
        with patch.object(app, "require_admin"), patch.object(app, "load_current_user", create=True), patch.object(app, "get_setting", side_effect=lambda key, default="", db=None: saved.get(key, default)), \
                patch.object(app, "mail_is_configured", return_value=True), patch.object(app, "send_email", side_effect=lambda *a: sent.append(a)), patch.object(app, "flash") as flash, \
                patch.object(app, "validate_csrf", create=True), app.app.test_request_context("/admin/alerts/test", method="POST"):
            self.assertEqual(app.admin_test_alert().status_code, 302)
            self.assertEqual((sent[0][0], sent[0][1]), ("a@b.org", "FetchM: test message, nothing is wrong"))
            saved["alert_emails"] = ""
            app.admin_test_alert()
        self.assertEqual(len(sent), 1)
        self.assertIn("Save an e-mail address first", flash.call_args[0][0])

    def test_the_settings_form_offers_the_address(self):
        page = (Path(app.__file__).parent / "templates" / "admin_overview_v2.html").read_text(encoding="utf-8")
        self.assertIn('name="alert_emails"', page)

    def test_an_unreachable_database_is_reported(self):
        with app.app.app_context(), patch.object(app, "refresh_status", side_effect=OSError("connection refused")), patch.object(app, "alert_addresses", return_value=["a@b.org"]), \
                patch.object(app, "mail_is_configured", return_value=True), patch.object(app, "present_problems", return_value={"refresh": "x"}), patch.object(app, "DATA_DIR", self.path.parent), \
                patch.object(app, "send_alert") as send, self.assertLogs(level="ERROR"):
            app.watch_refresh()
        self.assertIn("connection refused", send.call_args[0][1][0])


class HousekeepingTests(unittest.TestCase):
    def lists(self, *items):
        return [{"snapshot_id": f"{day}T180000Z_genbank_bacteria_root", "status": status, "members": members, "busy": False} for day, status, members in items]

    def test_which_lists_may_go(self):
        lists = self.lists(("20261221", "completed", 9), ("20261207", "completed", 8), ("20261123", "completed", 7), ("20261026", "failed", 3), ("20261012", "completed", 0), ("20270104", "failed", 2))
        lists.append({"snapshot_id": "validation_20260525_rest_pages", "status": "completed", "members": 5, "busy": False})
        go = lambda *protected: [item["snapshot_id"][:8] for item in housekeeping.snapshots_to_remove(lists, protected)]
        active, previous = lists[0]["snapshot_id"], lists[1]["snapshot_id"]
        self.assertEqual(go(active, previous), ["20261123", "20261026"])
        self.assertEqual(go(lists[2]["snapshot_id"], ""), ["20261026"])  # Somebody went back to an older one: it stays.
        self.assertEqual((go(), go("", ""), go("unknown")), ([], [], []))
        lists[2]["busy"] = True
        self.assertEqual(go(active, previous), ["20261026"])

    def test_the_numbers_are_saved_and_counted_first(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        path = housekeeping.save_list(folder, "20261123T180000Z_genbank_bacteria_root", ["GCA_1.1", "GCA_2.1"], 2)
        self.assertEqual(gzip.open(path, "rt").read().split(), ["GCA_1.1", "GCA_2.1"])
        with self.assertRaises(RuntimeError):
            housekeeping.save_list(folder, "x", ["GCA_1.1"], 2)
        self.assertEqual([item.name for item in folder.iterdir()], [path.name])

    def test_reports(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        names = {key: key * 24 for key in "abcdef"}
        rows = []
        for number, (key, name) in enumerate(names.items()):
            (folder / name).mkdir()
            rows.append({"id": number, "cache_key": name, "status": "running" if key == "c" else "completed", "completed_at": "2027-01-04" if key == "d" else "2026-12-01", "requested_at": ""})
        rows.append({"id": 9, "cache_key": "../jobs", "status": "completed", "completed_at": "2026-12-01", "requested_at": ""})
        removed = housekeeping.remove_reports(rows, folder, wanted=lambda row: row["cache_key"][0] == "a", keep_folders=[names["b"]], finished_before="2027-01-01")
        self.assertEqual(removed, [4, 5])  # a is wanted, b holds all genomes, c is being made, d is new
        self.assertEqual(sorted(path.name[0] for path in folder.iterdir()), list("abcd"))

    def test_folders(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        for name in ("old", "older", "shown"):
            (folder / name).mkdir()
            os.utime(folder / name, (1000, 1000))
        (folder / "new").mkdir()
        self.assertEqual(housekeeping.remove_folders(folder.iterdir(), [], older_than=5000), [])
        self.assertEqual(sorted(housekeeping.remove_folders(folder.iterdir(), [folder / "shown"], older_than=5000)), ["old", "older"])

    def test_a_report_of_the_present_data_is_wanted(self):
        row = {"snapshot_id": "s", "rule_fingerprint": "r", "taxon_rank": "genus", "taxon_name": "Vibrio", "include_provisional": 1, "country": "", "cache_key": app.canonical_report_cache_key("s", "r", "genus", "Vibrio")}
        self.assertTrue(app.report_is_wanted(row, "s", "r"))
        self.assertFalse(app.report_is_wanted(row, "s", "new rules"))
        self.assertFalse(app.report_is_wanted({**row, "cache_key": "0" * 24}, "s", "r"))


class RereadTests(unittest.TestCase):
    def test_what_counts_as_a_change(self):
        before = {"A": "2351.0", "B": None, "C": "absent", "D": "Haemophilus parainfluenzae", "FetchM_Standardized_At": "x"}
        after = {"A": 2351, "B": "", "D": "Parahaemophilus parainfluenzae", "E": "OK", "FetchM_Standardized_At": "y"}
        self.assertEqual(sorted(reread_records.changes(before, after)), ["D", "E"])

    def test_corrections_are_taken_and_lost_values_kept(self):
        stored = app.normalize_managed_metadata_row({"Assembly Accession": "GCA_1.1", "Organism Name": "Escherichia coli", "Assembly BioSample Accession": "SAMN1", "BioSample Accession": "SAMN1", "Host": "Homo sapiens",
                                                     "Geographic Location": "USA", "Collection Date": "2016", "CheckM completeness": "99.1"}, force_standardization=True)[0]
        report = {"accession": "GCA_1.1", "organism": {"organism_name": "Escherichia coli"}, "assembly_info": {"biosample": {"accession": "SAMN1", "attributes": [
            {"name": "host", "value": "Bos taurus"}, {"name": "isolation_source", "value": "milk"}]}}}
        after = reread_records.read_again((stored, report))
        self.assertEqual((after["Host"], after["Isolation Source"]), ("Bos taurus", "milk"))
        self.assertEqual((after["Country"], str(after["Collection_Date_SD"]), after["CheckM completeness"]), ("United States", "2016", "99.1"))
        self.assertEqual(after["Fields From Earlier Record"], "Geographic Location, Collection Date")
        self.assertFalse(reread_records.changes(after, reread_records.read_again((after, report))))

    def test_a_withdrawn_genome_does_not_cost_its_neighbours(self):
        def fetch(accessions, **_):
            if "GCA_7.1" in accessions:
                raise RuntimeError("Metadata response missing 1 requested accessions.")
            return [{"accession": name} for name in accessions]
        with patch.object(reread_records, "fetch_reports", side_effect=fetch):
            found = reread_records.tolerant_reports([f"GCA_{number}.1" for number in range(20)], "")
        self.assertEqual(len(found), 19)

    def test_the_whole_tool(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        report = lambda number: {"accession": f"GCA_{number}.1", "organism": {"organism_name": "Vibrio cholerae"}, "checkm_info": {"completeness": 99.5},
                                 "assembly_info": {"biosample": {"accession": f"SAMN{number}", "attributes": [{"name": "geo_loc_name", "value": "Bangladesh"}]}}}
        blank = {f"GCA_{number}.1": {"Assembly Accession": f"GCA_{number}.1"} for number in range(1, 5)}
        present = {name: reread_records.read_again((row, report(name[4]))) for name, row in blank.items()}
        present["GCA_2.1"]["CheckM completeness"] = None
        present["GCA_3.1"]["Country"] = "India"
        def run(*more):
            shown = io.StringIO()
            with patch.object(reread_records, "older_accessions", return_value=list(present)), patch.object(reread_records, "stored_rows", side_effect=lambda names: {name: present[name] for name in names}), \
                    patch.object(reread_records, "tolerant_reports", side_effect=lambda names, key: [report(name[4]) for name in names]), patch.object(reread_records, "insert_inventory_batch") as records, \
                    patch.object(reread_records, "seed_standardized_metadata_batch", side_effect=lambda snapshot, rows, **_: {"seeded": len(rows)}) as labels, \
                    patch("sys.argv", ["x", "--snapshot-id", "s", "--part", "1", "--workers", "1", "--folder", str(folder), *more]), redirect_stdout(shown):
                code = reread_records.main()
            return code, json.loads(shown.getvalue().splitlines()[-1]), records, labels
        code, summary, records, labels = run("--dry-run")
        self.assertEqual((code, summary["read"], summary["changed"], summary["relabelled"], summary["written"]), (0, 4, 2, 1, 0))
        records.assert_not_called(), labels.assert_not_called()
        code, summary, records, labels = run()
        self.assertEqual((summary["written"], [row["Assembly Accession"] for row in labels.call_args[0][1]]), (2, ["GCA_2.1", "GCA_3.1"]))
        lines = gzip.open(folder / summary["list"], "rt").read().splitlines()
        self.assertIn("GCA_2.1,CheckM completeness,,99.5", lines)
        self.assertIn("GCA_3.1,Country,India,Bangladesh", lines)
        with patch.object(reread_records, "MOST_LABEL_CHANGES", 0.01), patch.object(reread_records, "verdict", return_value="too many"):
            code, summary, records, labels = run()
        self.assertEqual((code, summary["stopped"], summary["written"]), (3, "too many", 0))
        labels.assert_not_called()

    def test_when_nothing_is_written(self):
        self.assertEqual(reread_records.verdict(5000, 4990, 40), "")
        self.assertIn("returned only 100", reread_records.verdict(5000, 100, 0))
        self.assertIn("another label", reread_records.verdict(5000, 5000, 400))

    def test_a_failure_does_not_stop_the_refresh_and_is_reported(self):
        saved = {}
        def run(result):
            with app.app.app_context(), patch.object(app, "get_setting", side_effect=lambda key, default="", db=None: saved.get(key, default)), patch.object(app, "set_setting", side_effect=lambda key, value, db=None: saved.__setitem__(key, value)), \
                    patch.object(app.subprocess, "run", side_effect=result), patch.object(app, "record_audit_event"):
                app.reread_older_records(f"snapshot {len(saved)}")
        run([SimpleNamespace(returncode=3, stdout=json.dumps({"stopped": "NCBI returned only 1 of 9 genomes."}), stderr="")])
        self.assertEqual((saved["record_reread_problem"], saved.get("record_reread_next", "0")), ("NCBI returned only 1 of 9 genomes.", "0"))
        saved["record_reread_snapshot"] = ""
        run([SimpleNamespace(returncode=0, stdout=json.dumps({"part": 0, "stopped": ""}), stderr="")])
        self.assertEqual((saved["record_reread_problem"], saved["record_reread_next"]), ("", "1"))
        saved["record_reread_snapshot"] = ""
        run(app.subprocess.TimeoutExpired("x", 1))
        self.assertIn("longer than 3 hours", saved["record_reread_problem"])


class SummaryTests(unittest.TestCase):
    def test_a_sudden_fall_is_pointed_out(self):
        before = {"genomes": 3_800_000, "unknown_words": 0, "country": 3_400_000, "host": 2_000_000, "source": 3_000_000, "year": 3_000_000}
        new = {"genomes": 100_000, "unknown_words": 900, "country": 20_000, "host": 50_000, "source": 80_000, "year": 80_000}
        with patch.object(store, "new_genome_labels", return_value={"new": new, "before": before, "total": 3_900_000}):
            text = "\n".join(app.refresh_summary_lines("s"))
        self.assertIn("3,900,000 genomes; 100,000 are new", text)
        self.assertIn("- country: 20% (89%)", text)
        self.assertIn("country are filled far less often", text)
        self.assertIn("900 new genomes", text)


@unittest.skipUnless(os.environ.get("FETCHM_TEST_REFRESH_POSTGRES") == "1", "requires an empty throwaway PostgreSQL database")
class WholeStoryTests(unittest.TestCase):
    """A refresh with every kind of trouble, on a real but empty database. Only the clock and the tools are made up."""

    def setUp(self):
        with store.connect() as connection:
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM pg_tables WHERE schemaname = 'public'").fetchone()[0], 0, "not an empty database")
        self.addCleanup(self.wipe)
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.settings = {"canonical_pipeline_schedule_enabled": "1", "canonical_pipeline_interval_days": "14", "canonical_pipeline_schedule_hour_utc": "18", "alert_emails": "a@b.org", "record_reread_parts": "0"}
        self.mail, self.now = [], T
        for target, name, value in (
            (app, "get_setting", lambda key, default="", db=None: self.settings.get(key, default)), (app, "set_setting", lambda key, value, db=None: self.settings.__setitem__(key, value)),
            (app, "record_audit_event", lambda *a, **k: None), (app, "mail_is_configured", lambda: True), (app, "send_email", lambda to, subject, lines: self.mail.append((subject, "\n".join(lines)))),
            (app, "backup_status", lambda: {"day": "x", "warning": False, "failed": ""}), (app, "DATA_DIR", self.folder), (app, "utc_now_dt", lambda: self.now), (store, "utc_now", lambda: self.now),
            (app, "queue_global_insights_generation", lambda *a, **k: ("gi", [])), (app, "activate_verified_canonical_snapshot", self.activate), (app, "LEAST_FREE_BYTES", 0),
            (app, "DB_PATH", self.folder / "site.db"), (app, "CANONICAL_METADATA_REPORTS_DIR", self.folder / "reports"), (app, "global_insights_root", lambda: self.folder / "insights"),
        ):
            self.enterContext(patch.object(target, name, value))
        self.enterContext(patch.dict(app._refresh_step_tried, clear=True))
        self.enterContext(app.app.app_context())
        with app.get_sqlite_connection() as db:
            db.execute("CREATE TABLE canonical_metadata_report_tasks (id INTEGER, cache_key TEXT, status TEXT)")
            db.commit()

    def wipe(self):
        store._schema_ready.clear()
        with store.connect() as connection:
            connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
            connection.commit()

    def activate(self, snapshot_id, *, automatic):
        self.settings["canonical_active_snapshot_id"] = snapshot_id
        return {}, None

    def at(self, hours):
        self.now = T + hours * H
        app._refresh_step_tried.clear()
        app.watch_refresh()

    def ask(self, sql, *values):
        with store.connect() as connection:
            result = connection.execute(sql, values)
            rows = result.fetchall() if result.description else []
            connection.commit()
        return rows

    def fill(self, snapshot, names, labelled=True):
        store.start_inventory_snapshot(snapshot, "test", None)
        store.insert_inventory_batch(snapshot, [{"accession": name, "organism": {"organism_name": "Vibrio cholerae", "tax_id": 666}} for name in names])
        store.finish_inventory_snapshot(snapshot, len(names), 0, 0)
        if labelled:
            store.seed_standardized_metadata_batch(snapshot, [{"Assembly Accession": name, "Country": "Bangladesh", "Organism Name": "Vibrio cholerae"} for name in names], rule_fingerprint="r")

    def test_the_refresh_gets_through(self):
        store.bootstrap_schema()
        queue = lambda: store.queue_inventory_task("scheduled-canonical-pipeline", continue_after=True)[0]
        first = queue()
        app.set_canonical_auto_publish_intent(first, True)
        task = store.claim_inventory_task("old:1")
        self.now = T + H
        store.finish_inventory_task(task["id"], "failed", "500 Server Error for url: https://x")
        self.at(1.1)
        self.assertIn("stopped while reading the list", self.mail[-1][1])
        self.at(3.9)
        self.assertIsNone(store.active_canonical_pipeline_task())
        self.at(4.1)  # three hours after the failure
        second, status, stage = store.active_canonical_pipeline_task()
        self.assertEqual((status, stage, second != first), ("pending", "inventory", True))
        self.assertTrue(app.canonical_auto_publish_intended(second))
        self.at(4.2)
        self.assertEqual(len(self.mail), 1)  # It is only being tried again, so it is not solved yet.

        task = store.claim_inventory_task("old:1")
        self.assertEqual(store.recover_interrupted_tasks()["again"], [f"canonical_inventory_task:{second}"])  # power cut
        task = store.claim_inventory_task("new:1")
        self.assertEqual(task["snapshot_id"], second)
        self.fill(second, ["GCA_000000001.1", "GCA_000000002.1"], labelled=False)
        self.now = T + 6 * H
        store.finish_inventory_task(task["id"], "completed")  # and the worker dies before it asks for the next step
        self.at(6.5)
        self.assertEqual(store.active_canonical_pipeline_task()[2], "metadata_seed")
        task = store.claim_metadata_seed_task("new:1")
        store.finish_metadata_seed_task(task["id"], "completed")
        app.maybe_queue_next_canonical_pipeline_task("metadata_seed", second, True)
        task = store.claim_metadata_fetch_task("new:1")
        self.now = T + 7 * H
        store.finish_metadata_fetch_task(task["id"], "failed", "Metadata response missing 1 requested accessions.")
        self.at(8.9)
        self.assertIsNone(store.active_canonical_pipeline_task())
        self.at(9.1)
        self.assertEqual(store.active_canonical_pipeline_task()[2], "metadata_fetch")
        task = store.claim_metadata_fetch_task("new:1")
        store.seed_standardized_metadata_batch(second, [{"Assembly Accession": name, "Country": "Bangladesh", "Organism Name": "Vibrio cholerae"} for name in ("GCA_000000001.1", "GCA_000000002.1")], rule_fingerprint="r")
        store.finish_metadata_fetch_task(task["id"], "completed")
        app.maybe_queue_next_canonical_pipeline_task("metadata_fetch", second, True)
        for time_ in range(3):
            self.assertIsNotNone(store.claim_partition_task("x:1"))
            self.assertIsNone(store.claim_partition_task("x:2"))  # Without the recovery it would stay like this for ever.
            self.assertTrue(store.recover_interrupted_tasks()["again"])
        with patch.object(app.subprocess, "run", return_value=SimpleNamespace(returncode=0, stdout="{}", stderr="")):
            self.assertTrue(app.process_canonical_partition_task("x:3"))
        self.assertEqual(self.settings["canonical_active_snapshot_id"], second)
        self.assertIn("2 are new", self.mail[-1][1])
        self.at(11)
        self.assertEqual(self.mail[-1][0], "FetchM: solved")
        self.assertFalse(json.loads((self.folder / "open_problems.json").read_text()))
        self.assertEqual(store.refresh_state()["tries"], 0)

    def test_it_stops_after_three_repeats_and_waits_for_the_ordinary_day(self):
        store.bootstrap_schema()
        store.queue_inventory_task("scheduled-canonical-pipeline", continue_after=True)
        lists, hours = 1, 0
        for hours in range(1, 330):
            self.now = T + hours * H
            if (task := store.claim_inventory_task("w:1")) is not None:
                store.finish_inventory_task(task["id"], "failed", "500")
            self.at(hours)
        self.assertEqual(self.ask("SELECT COUNT(*) FROM canonical_inventory_task")[0][0], 4)
        self.assertLess(len(self.mail), 12)

    def test_a_step_that_always_stops_the_server_is_given_up(self):
        store.bootstrap_schema()
        store.queue_inventory_task("scheduled-canonical-pipeline", continue_after=True)
        for _ in range(3):
            store.claim_inventory_task("w:1")
            self.assertTrue(store.recover_interrupted_tasks()["again"])
        store.claim_inventory_task("w:1")
        self.assertTrue(store.recover_interrupted_tasks()["failed"])
        self.assertEqual(store.refresh_state()["inventory"]["status"], "failed")

    def test_old_lists_are_saved_and_removed_but_no_genome_or_label(self):
        store.bootstrap_schema()
        names = [f"GCA_00000000{number}.1" for number in range(1, 6)]
        lists = [f"2026{month}T180000Z_genbank_bacteria_root" for month in ("1123", "1207", "1221")]
        for number, name in enumerate(lists):
            self.fill(name, names[:3 + number])
        labels = self.ask("SELECT assembly_accession, standardized_payload FROM assembly_standardization ORDER BY 1")
        self.settings.update(canonical_active_snapshot_id=lists[2], previous_canonical_active_snapshot_id=lists[1])
        with patch.object(app, "latest_canonical_snapshot", return_value={"snapshot_id": lists[2], "rule_fingerprint": "r"}):
            done = app.tidy_old_copies()
            self.assertEqual(done["lists"], [lists[0]])
            self.assertEqual(app.tidy_old_copies()["lists"], [])
        self.assertEqual(gzip.open(self.folder / "genome_lists" / f"{lists[0]}.txt.gz", "rt").read().split(), names[:3])
        self.assertEqual({item["snapshot_id"]: item["members"] for item in store.snapshot_sizes()}, {lists[0]: 0, lists[1]: 4, lists[2]: 5})
        self.assertEqual(self.ask("SELECT assembly_accession, standardized_payload FROM assembly_standardization ORDER BY 1"), labels)
        self.assertEqual(self.ask("SELECT COUNT(*) FROM assembly_master")[0][0], 5)
        numbers = store.new_genome_labels(lists[2], one_in=1)
        self.assertEqual((numbers["new"]["genomes"], numbers["before"]["country"], numbers["total"]), (1, 4, 5))


if __name__ == "__main__":
    unittest.main()
