"""Files of finished jobs go after a week, and the genome database is set up once per process."""

import os
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import app
import dataset_production_store as store
from test_metadata_standardization_regressions import isolated_initialized_app_client


def days_ago(days):
    return (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()


class JobFiles(unittest.TestCase):
    def setUp(self):
        self.client = self.enterContext(isolated_initialized_app_client())
        self.enterContext(app.app.app_context())
        self.jobs = Path(app.JOBS_DIR)

    def job(self, name, status, age, listed=True):
        folder = self.jobs / name
        folder.mkdir(parents=True)
        (folder / "genome.fna").write_text(">a\nACGT\n")
        when = (datetime.now() - timedelta(days=age)).timestamp()
        os.utime(folder, (when, when))
        if listed:
            db = app.get_db()
            columns = {row["name"]: row for row in db.execute("PRAGMA table_info(jobs)")}
            values = {name_: "" if "TEXT" in row["type"] else 0 for name_, row in columns.items() if row["notnull"] and row["dflt_value"] is None}
            values.update(id=name, status=status, mode="seq", created_at=days_ago(age), updated_at=days_ago(age), command_json="[]")
            db.execute(f"INSERT INTO jobs ({', '.join(values)}) VALUES ({', '.join('?' * len(values))})", list(values.values()))
            db.commit()

    def left(self):
        return sorted(path.name for path in self.jobs.iterdir()), sorted(row["id"] for row in app.get_db().execute("SELECT id FROM jobs"))

    def test_only_finished_jobs_older_than_a_week_go(self):
        self.job("old-done", "completed", 8)
        self.job("old-cancelled", "cancelled", 100)
        self.job("old-running", "running", 30)
        self.job("old-queued", "queued", 30)
        self.job("new-done", "completed", 6)
        self.job("forgotten-folder", "", 9, listed=False)
        self.job("new-folder", "", 1, listed=False)
        app.remove_expired_job_files()
        self.assertEqual(self.left(), (["new-done", "new-folder", "old-queued", "old-running"], ["new-done", "old-queued", "old-running"]))
        event = app.get_db().execute("SELECT * FROM audit_log WHERE action = 'jobs.files_expired'").fetchall()
        self.assertEqual(len(event), 1)

    def test_the_date_shown_is_a_week_after_the_end(self):
        job = SimpleNamespace(status="completed", updated_at="2026-12-25T10:00:00+00:00")
        self.assertEqual(app.job_files_until(job), "1 January 2027")
        self.assertEqual(app.job_files_until(SimpleNamespace(status="running", updated_at=job.updated_at)), "")

    def test_help_page_says_it(self):
        self.assertIn(b"kept for 7 days", self.client.get("/help").data)


class BackupStatus(unittest.TestCase):
    def test_warns_when_missing_old_or_failed(self):
        with isolated_initialized_app_client():
            path = Path(app.DATA_DIR) / "backup_status.json"
            self.assertTrue(app.backup_status()["warning"])
            for text, warning in ((f'{{"finished_at": "{days_ago(2)}", "size": "20G", "failed_at": null}}', False), (f'{{"finished_at": "{days_ago(10)}"}}', True),
                                  (f'{{"finished_at": "{days_ago(2)}", "failed_at": "{days_ago(0)}"}}', True), ("broken", True), ("[]", True)):
                path.write_text(text)
                self.assertEqual(app.backup_status()["warning"], warning, text)


class SchemaOnce(unittest.TestCase):
    def test_statements_that_lock_tables_run_once(self):
        connection = MagicMock()
        manager = MagicMock()
        manager.__enter__.return_value = connection
        with patch.object(store, "_schema_ready", set()), patch.object(store, "connect", return_value=manager), patch.dict(os.environ, {store.DATASET_DATABASE_URL_ENV: "postgresql://x/y"}):
            for _ in range(3):
                store.bootstrap_schema()
            self.assertEqual(connection.execute.call_count, 1)

    def test_a_failure_is_tried_again(self):
        with patch.object(store, "_schema_ready", set()), patch.dict(os.environ, {store.DATASET_DATABASE_URL_ENV: "postgresql://x/y"}):
            with patch.object(store, "connect", side_effect=RuntimeError("away")) as connect:
                for _ in range(2):
                    with self.assertRaises(RuntimeError):
                        store.bootstrap_schema()
                self.assertEqual(connect.call_count, 2)


if __name__ == "__main__":
    unittest.main()
