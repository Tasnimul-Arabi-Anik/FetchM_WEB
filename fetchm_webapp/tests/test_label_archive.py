"""Labels are saved before they are overwritten, one previous version is kept, and it can be restored."""

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import dataset_production_store as store
from tools import fetch_canonical_missing_metadata, label_archive, restandardize_canonical_metadata


class ArchiveFilesTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.dict(os.environ, {"FETCHM_WEBAPP_LABEL_ARCHIVE_DIR": str(self.directory)}))

    def add(self, name, created, **extra):
        target, _path = label_archive._paths(name)
        target.write_bytes(b"x")
        manifest = {"name": name, "state": "complete", "created_at": created, "bytes": 1, "rows": 1, "sha256": label_archive._sha256(target), **extra}
        label_archive._write_manifest(manifest)

    def test_one_previous_version_is_kept(self):
        self.add("labels_a", "2026-01-01")
        self.add("labels_b", "2026-02-01")
        self.add("labels_c", "2026-03-01")
        self.add("labels_paper", "2025-12-01", keep=True)
        self.assertEqual(label_archive.prune_archives(), ["labels_b", "labels_a"])
        self.assertEqual([item["name"] for item in label_archive.list_archives()], ["labels_c", "labels_paper"])
        self.assertEqual(label_archive.prune_archives(), [])

    def test_retry_after_a_failed_run_keeps_the_original_labels(self):
        self.add("labels_a", "2026-01-01", run="completed")
        self.add("labels_b", "2026-02-01", run="pending")
        self.add("labels_c", "2026-02-02", run="pending")
        self.assertEqual(label_archive.prune_archives(), ["labels_c", "labels_a"])
        self.add("labels_d", "2026-03-01", run="pending")
        self.assertEqual(label_archive.prune_archives(), ["labels_b"])
        self.assertEqual([item["name"] for item in label_archive.list_archives()], ["labels_d"])

    def test_changed_file_is_refused(self):
        self.add("labels_a", "2026-01-01")
        label_archive.verify_archive("labels_a")
        label_archive._paths("labels_a")[0].write_bytes(b"y")
        with self.assertRaises(label_archive.ArchiveError):
            label_archive.verify_archive("labels_a")

    def test_only_archive_names_are_accepted(self):
        for name in ("../secret", "labels_../x", "other"):
            with self.assertRaises(label_archive.ArchiveError):
                label_archive._paths(name)

    def test_full_disk_stops_the_save(self):
        with patch.object(label_archive.shutil, "disk_usage", return_value=type("Usage", (), {"free": 1024})()), self.assertRaises(label_archive.ArchiveError):
            label_archive.save_archive()

    def test_nothing_is_overwritten_when_the_save_fails(self):
        for module, arguments, first_read in (
            (restandardize_canonical_metadata, [], "rows_to_restandardize"),
            (fetch_canonical_missing_metadata, ["--refetch-all"], "inventory_accession_batch"),
        ):
            with self.subTest(module=module.__name__), patch.object(module, "save_archive", side_effect=label_archive.ArchiveError("disk full")), \
                    patch.object(module, first_read) as read, patch.object(module, "seed_standardized_metadata_batch") as write, \
                    patch.object(restandardize_canonical_metadata, "host_lineages_can_be_read", return_value=True), patch("sys.argv", ["tool", "--snapshot-id", "s", *arguments]):
                self.assertEqual(module.main(), 1)
                read.assert_not_called()
                write.assert_not_called()

    def test_nothing_is_overwritten_without_the_taxonomy_of_hosts(self):
        module = restandardize_canonical_metadata
        with patch.object(module, "host_lineages_can_be_read", return_value=False), patch.object(module, "save_archive") as save, patch.object(module, "rows_to_restandardize") as read, \
                patch("sys.argv", ["tool", "--snapshot-id", "s"]):
            self.assertEqual(module.main(), 1)
        save.assert_not_called()
        read.assert_not_called()

    def test_the_usual_refresh_does_not_save_a_copy(self):
        module = fetch_canonical_missing_metadata
        coverage = {"missing_standardized_assemblies": 0}
        with patch.object(module, "save_archive") as save, patch.object(module, "missing_standardized_accession_batch", return_value=[]), \
                patch.object(module, "standardized_metadata_coverage", return_value=coverage), patch.object(module, "generate_host_monitoring", return_value={}), \
                patch("sys.argv", ["tool", "--snapshot-id", "s", "--standardization-workers", "1"]):
            self.assertEqual(module.main(), 0)
        save.assert_not_called()


@unittest.skipUnless(os.environ.get("FETCHM_TEST_ARCHIVE_POSTGRES") == "1", "requires an empty throwaway PostgreSQL database")
class ArchiveDatabaseTests(ArchiveFilesTests):
    def setUp(self):
        super().setUp()
        store.bootstrap_schema()
        with store.connect() as connection:
            connection.execute("TRUNCATE assembly_standardization, bacterial_inventory_membership, assembly_master, bacterial_inventory_snapshot CASCADE")
            connection.execute(
                "INSERT INTO bacterial_inventory_snapshot (snapshot_id, status, requested_at, source_database, canonical_accession_namespace, taxon_id, invocation) "
                "VALUES ('s', 'completed', now(), 'genbank', 'GCA', 2, 'test')"
            )
            for accession in [*(f"GCA_{number}" for number in range(2500)), "GCA_added"]:
                connection.execute(
                    "INSERT INTO assembly_master (assembly_accession, canonical_accession_namespace, source_database, first_seen_snapshot_id, latest_snapshot_id, raw_fingerprint, raw_payload, updated_at) "
                    "VALUES (%s, 'GCA', 'genbank', 's', 's', 'x', '{}', now())", (accession,),
                )
            connection.commit()
        self.write({f"GCA_{number}": "old label" for number in range(2500)}, "sha256:old")

    def write(self, labels, rule):
        with store.connect() as connection:
            for accession, label in labels.items():
                payload = {"Assembly Accession": accession, "Isolation_Source_SD": label, "Isolation Source": "line one\nline\ttwo \\\\ \u00e9 \"quoted\""}
                connection.execute(
                    "INSERT INTO assembly_standardization VALUES (%s, 'in', %s, %s, 'x', now()) ON CONFLICT (assembly_accession) DO UPDATE SET "
                    "rule_fingerprint = EXCLUDED.rule_fingerprint, standardized_payload = EXCLUDED.standardized_payload, updated_at = now()",
                    (accession, rule, store.Jsonb(payload)),
                )
            connection.commit()

    def rows(self):
        with store.connect() as connection:
            return connection.execute(f"SELECT {label_archive.COLUMNS} FROM assembly_standardization ORDER BY assembly_accession").fetchall()

    def test_save_overwrite_restore(self):
        before = self.rows()
        manifest = label_archive.save_archive(reason="test")
        self.assertEqual((manifest["rows"], manifest["rule_fingerprint"]), (2500, "sha256:old"))
        self.write({**{f"GCA_{number}": "new label" for number in range(2500)}, "GCA_added": "new label"}, "sha256:new")
        self.assertNotEqual(self.rows()[:2500], before)
        self.assertEqual(label_archive.restore_archive(manifest["name"])["restored_rows"], 2500)
        after = self.rows()
        self.assertEqual([row for row in after if row[0] != "GCA_added"], before)
        self.assertEqual(len(after), 2501)

    def test_cut_off_file_changes_nothing(self):
        manifest = label_archive.save_archive()
        target, _path = label_archive._paths(manifest["name"])
        raw = subprocess.run(["zstd", "-dc", str(target)], capture_output=True, check=True).stdout
        short = subprocess.run(["zstd", "-qc"], input=b"\n".join(raw.split(b"\n")[:100]) + b"\n", capture_output=True, check=True).stdout
        target.write_bytes(short)
        manifest["sha256"] = label_archive._sha256(target)
        label_archive._write_manifest(manifest)
        self.write({f"GCA_{number}": "new label" for number in range(2500)}, "sha256:new")
        current = self.rows()
        with self.assertRaises(label_archive.ArchiveError):
            label_archive.restore_archive(manifest["name"])
        self.assertEqual(self.rows(), current)


if __name__ == "__main__":
    unittest.main()
