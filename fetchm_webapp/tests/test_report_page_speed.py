"""The rule version is remembered between requests, and the landing page skips a count it does not show."""

import threading
import unittest
from unittest.mock import patch

import app


class RuleFingerprintCacheTests(unittest.TestCase):
    def setUp(self):
        app._canonical_rule_fingerprints.clear()
        app._canonical_rule_fingerprint_refreshing.clear()
        self.now = 1000.0
        self.calls = []
        self.value = "rules-1"
        self.enterContext(patch.object(app.time, "monotonic", lambda: self.now))
        self.enterContext(patch.object(app, "query_canonical_rule_fingerprint", self.query))

    def query(self, snapshot_id):
        self.calls.append(snapshot_id)
        return self.value

    def finish_refresh(self):
        for thread in threading.enumerate():
            if thread is not threading.current_thread() and thread.daemon:
                thread.join(2)

    def test_second_request_does_not_query(self):
        self.assertEqual([app.canonical_rule_fingerprint("a") for _ in range(3)], ["rules-1"] * 3)
        self.assertEqual(self.calls, ["a"])

    def test_a_new_snapshot_is_looked_up(self):
        app.canonical_rule_fingerprint("a")
        app.canonical_rule_fingerprint("b")
        self.assertEqual(self.calls, ["a", "b"])

    def test_old_value_is_served_once_and_replaced(self):
        app.canonical_rule_fingerprint("a")
        self.value = "rules-2"
        self.now += app.CANONICAL_RULE_FINGERPRINT_TTL_SECONDS + 1
        self.assertEqual(app.canonical_rule_fingerprint("a"), "rules-1")
        self.finish_refresh()
        self.assertEqual(app.canonical_rule_fingerprint("a"), "rules-2")
        self.assertEqual(len(self.calls), 2)

    def test_very_old_value_is_not_served(self):
        app.canonical_rule_fingerprint("a")
        self.value = "rules-2"
        self.now += app.CANONICAL_RULE_FINGERPRINT_MAX_AGE_SECONDS + 1
        self.assertEqual(app.canonical_rule_fingerprint("a"), "rules-2")

    def test_fresh_always_queries_and_updates(self):
        app.canonical_rule_fingerprint("a")
        self.value = "rules-2"
        self.assertEqual(app.canonical_rule_fingerprint("a", fresh=True), "rules-2")
        self.assertEqual(app.canonical_rule_fingerprint("a"), "rules-2")

    def test_unknown_and_failures_are_not_remembered(self):
        self.value = "unknown"
        self.assertEqual(app.canonical_rule_fingerprint("a"), "unknown")
        self.value = "rules-1"
        self.assertEqual(app.canonical_rule_fingerprint("a"), "rules-1")
        self.now += app.CANONICAL_RULE_FINGERPRINT_TTL_SECONDS + 1
        with patch.object(app, "query_canonical_rule_fingerprint", side_effect=RuntimeError("database away")):
            self.assertEqual(app.canonical_rule_fingerprint("a"), "rules-1")
            self.finish_refresh()
        self.assertEqual(app._canonical_rule_fingerprint_refreshing, set())

    def test_requests_that_arrive_together_share_one_query(self):
        gate = threading.Event()

        def slow(snapshot_id):
            self.calls.append(snapshot_id)
            gate.wait(2)
            return "rules-1"

        with patch.object(app, "query_canonical_rule_fingerprint", slow):
            threads = [threading.Thread(target=app.canonical_rule_fingerprint, args=("a",)) for _ in range(5)]
            for thread in threads:
                thread.start()
            gate.set()
            for thread in threads:
                thread.join(3)
        self.assertEqual(self.calls, ["a"])

    def test_global_insights_asks_for_a_fresh_value(self):
        with patch.object(app, "latest_canonical_snapshot", return_value=None) as lookup:
            app.canonical_global_insights_taxa()
        lookup.assert_called_once_with(fresh=True)



class HomeMetricsTests(unittest.TestCase):
    class Database:
        def __init__(self):
            self.queries = []

        def execute(self, query, *_args):
            self.queries.append(query)
            return self

        def fetchone(self):
            return {key: 7 for key in ("species_total", "species_ready", "genus_total", "genus_ready", "metadata_taxa_ready", "unique_assemblies", "open_reports", "total_reports")}

    def metrics(self, overview):
        database = self.Database()
        with patch.object(app, "get_db", return_value=database), patch.object(app, "load_latest_global_insights_summary", return_value=({"overview": overview}, None)):
            result = app.build_public_home_metrics()
        return result, any("COUNT(DISTINCT" in query for query in database.queries)

    def test_legacy_count_runs_only_when_it_is_shown(self):
        result, counted = self.metrics({"unique_assemblies": 100, "canonical_species_observed": 10, "genera_observed": 5})
        self.assertEqual((result["genome_total"], result["species_total"], counted), (100, 10, False))
        result, counted = self.metrics({})
        self.assertEqual((result["genome_total"], result["metrics_source"], counted), (7, "legacy_catalog", True))


if __name__ == "__main__":
    unittest.main()
