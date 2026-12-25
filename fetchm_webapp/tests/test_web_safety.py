"""Guards of the public site: addresses, limits, sessions, redirects, sizes and headers."""

import re
import sqlite3
import unittest
from unittest.mock import patch

import app
import web_safety
from test_metadata_standardization_regressions import isolated_initialized_app_client

PASSWORD = "correct horse 9"


class GuardTests(unittest.TestCase):
    def test_visitor_address(self):
        self.assertEqual(web_safety.visitor_address({"CF-Connecting-IP": "203.0.113.7", "X-Forwarded-For": "1.1.1.1"}, "172.18.0.1"), "203.0.113.7")
        self.assertEqual(web_safety.visitor_address({"X-Forwarded-For": "1.1.1.1"}, "172.18.0.1"), "172.18.0.1")
        self.assertEqual(web_safety.visitor_address({"CF-Connecting-IP": "<script>"}, None), "unknown")
        self.assertEqual(web_safety.shortened_address("203.0.113.7"), "203.0.113.0/24")
        self.assertEqual(web_safety.shortened_address("2001:db8:1:2::9"), "2001:db8:1::/48")
        self.assertEqual(web_safety.limit_group("2001:db8:1:2::9"), web_safety.limit_group("2001:db8:1:2::77"))

    def test_attempts_are_counted_per_visitor_and_forgotten(self):
        db = sqlite3.connect(":memory:")
        count = lambda who, now, action="a": web_safety.too_often(db, "s", action, who, 2, 100, now)
        self.assertEqual([count("x", 0), count("x", 1), count("x", 2), count("y", 2), count("x", 2, "b")], [False, False, True, False, False])
        self.assertFalse(count("x", 101))
        self.assertNotIn("x", [row[0] for row in db.execute("SELECT key FROM recent_attempts")])

    def test_only_paths_of_this_site(self):
        for good in ("/jobs", "/explore?f_country=India&by=host"):
            self.assertEqual(web_safety.own_path(good), good)
        for bad in ("//evil.example", "https://evil.example", "/\\evil.example", "javascript:alert(1)", "/a\nb", None, "", "jobs"):
            self.assertEqual(web_safety.own_path(bad), "", bad)


class SiteTests(unittest.TestCase):
    def setUp(self):
        self.client = self.enterContext(isolated_initialized_app_client())
        self.enterContext(patch.dict(app.app.config, TESTING=True))

    def post(self, path, client=None, **fields):
        client = client or self.client
        headers = fields.pop("headers", {})
        client.get("/help")
        with client.session_transaction() as session:
            token = session["_csrf_token"]
        return client.post(path, data={**fields, "_csrf_token": token}, headers=headers)

    def register(self, name="maria", client=None, **fields):
        return self.post("/register", client, username=name, email=f"{name}@example.org", password=PASSWORD, confirm_password=PASSWORD, **fields)

    def test_sign_in_never_leads_to_another_site(self):
        self.register()
        for target, expected in (("//evil.example", "/"), ("https://evil.example/", "/"), ("/jobs", "/jobs")):
            self.post("/logout")
            answer = self.post("/login?next=" + target, login_identifier="maria", password=PASSWORD)
            self.assertEqual((answer.status_code, answer.headers["Location"]), (302, expected))

    def test_wrong_passwords_block_only_that_visitor(self):
        self.register()
        self.post("/logout")
        codes = [self.post("/login", login_identifier=f"nobody{i}", password="x", headers={"CF-Connecting-IP": "203.0.113.7"}).status_code for i in range(12)]
        self.assertEqual(codes[:10] + codes[-1:], [200] * 10 + [429])
        self.assertEqual(self.post("/login", login_identifier="maria", password=PASSWORD, headers={"CF-Connecting-IP": "198.51.100.4", "X-Forwarded-For": "203.0.113.7"}).status_code, 302)

    def test_a_new_password_ends_old_sessions(self):
        self.register()
        self.assertEqual(self.client.get("/jobs").status_code, 200)
        with app.app.app_context():
            user = app.get_user_by_username("maria")
            app.update_user_password(int(user["id"]), "another horse 10")
        self.assertEqual(self.client.get("/jobs").status_code, 302)

    def test_admin_names_and_odd_names_cannot_be_registered(self):
        with patch.object(app, "ADMIN_USERS", {"kira"}):
            for name in ("kira", "\u212aira", "a b", "x", "<b>x</b>", "-abc"):
                self.register(name)
                with app.app.app_context():
                    self.assertIsNone(app.get_user_by_username(name), name)

    def test_password_reset_does_not_tell_who_has_an_account(self):
        self.register()
        self.post("/logout")
        texts = []
        with patch.object(app, "send_reset_email", side_effect=RuntimeError("smtp secret detail")), self.assertLogs(level="ERROR"):
            for name in ("maria", "nobody"):
                page = self.post("/forgot-password", identifier=name).data.decode()
                self.assertNotIn("smtp secret detail", page)
                texts.append(re.search(r'class="flash [^>]*>([^<]*)', page)[1])
        self.assertEqual(texts[0], texts[1])

    def test_large_forms_are_refused(self):
        self.client.get("/help")
        self.assertEqual(self.client.post("/report-problem", data={"message": "x" * (3 * 1024 * 1024)}).status_code, 413)
        self.assertEqual(self.post("/explore/list", accessions="GCA_000000001.1\n" * 60_000).status_code, 302)

    def test_headers_and_robots(self):
        answer = self.client.get("/help")
        self.assertIn("object-src 'none'", answer.headers["Content-Security-Policy"])
        self.assertEqual(answer.headers["X-Content-Type-Options"], "nosniff")
        self.assertIn("Disallow: /explore/", self.client.get("/robots.txt").data.decode())
        self.assertEqual(self.client.get("/favicon.ico").mimetype, "image/svg+xml")
        self.register()
        self.assertIn("no-store", self.client.get("/jobs").headers["Cache-Control"])

    def test_the_log_keeps_no_full_address(self):
        self.post("/login", login_identifier="x", password="y", headers={"CF-Connecting-IP": "203.0.113.7"})
        with app.app.app_context():
            self.assertEqual({row["ip_address"] for row in app.list_audit_log()}, {"203.0.113.0/24"})


if __name__ == "__main__":
    unittest.main()
