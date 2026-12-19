"""Access-control tests for the authenticated LAN WSGI entry point."""

import base64
import gc
import importlib
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from werkzeug.security import generate_password_hash


class WsgiAuthTests(unittest.TestCase):
    HOST = "192.168.50.169:5443"
    ORIGIN = f"https://{HOST}"
    PASSWORD = "test-only-password"

    @classmethod
    def setUpClass(cls):
        cls._temp_dir = tempfile.TemporaryDirectory()
        cls._startup_db = str(Path(cls._temp_dir.name) / "wsgi-startup.sqlite")
        env = {
            "ALERTS_DB": cls._startup_db,
            "DASHBOARD_HOST": cls.HOST,
            "DASHBOARD_LAN": "192.168.50.0/24",
            "DASHBOARD_PASSWORD_HASH": generate_password_hash(cls.PASSWORD),
        }
        cls._env_patch = patch.dict(os.environ, env)
        cls._env_patch.start()

        cls._orig_app_module = sys.modules.pop("app", None)
        sys.modules.pop("dashboard_wsgi", None)
        cls.app_module = importlib.import_module("app")
        cls.wsgi_module = importlib.import_module("dashboard_wsgi")

    @classmethod
    def tearDownClass(cls):
        sys.modules.pop("dashboard_wsgi", None)
        sys.modules.pop("app", None)
        if cls._orig_app_module is not None:
            sys.modules["app"] = cls._orig_app_module
        cls._env_patch.stop()
        gc.collect()
        cls._temp_dir.cleanup()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.addCleanup(gc.collect)
        self.db = str(Path(self.temp.name) / "alerts.db")
        self.app_module.ensure_alerts_schema(self.db)
        self.app_module.app.config.update(TESTING=True, ALERTS_DB=self.db)
        self.client = self.app_module.app.test_client()

    def _auth_header(self, username="admin", password=PASSWORD):
        token = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
        return {"Authorization": f"Basic {token}"}

    def _environ(self, addr="192.168.50.10"):
        return {"REMOTE_ADDR": addr}

    def test_rejects_non_lan_ip_and_wrong_host(self):
        non_lan = self.client.get(
            "/",
            headers={"Host": self.HOST, **self._auth_header()},
            environ_base=self._environ("203.0.113.10"),
        )
        self.assertEqual(non_lan.status_code, 403)

        wrong_host = self.client.get(
            "/",
            headers={"Host": "evil.example.test", **self._auth_header()},
            environ_base=self._environ(),
        )
        self.assertEqual(wrong_host.status_code, 403)

    def test_requires_valid_basic_auth(self):
        missing = self.client.get(
            "/",
            headers={"Host": self.HOST},
            environ_base=self._environ(),
        )
        self.assertEqual(missing.status_code, 401)
        self.assertIn("Basic", missing.headers.get("WWW-Authenticate", ""))

        wrong_pw = self.client.get(
            "/",
            headers={"Host": self.HOST, **self._auth_header(password="wrong")},
            environ_base=self._environ(),
        )
        self.assertEqual(wrong_pw.status_code, 401)

    def test_rejects_cross_origin_and_missing_origin_post(self):
        for headers in (
            {"Host": self.HOST, **self._auth_header()},
            {"Host": self.HOST, "Origin": "https://evil.example.test", **self._auth_header()},
        ):
            response = self.client.post(
                "/alerts",
                data={"commodity": "gas", "name": "Blocked", "threshold": "0.4", "email_to": "a@example.com"},
                headers=headers,
                environ_base=self._environ(),
            )
            self.assertEqual(response.status_code, 403)

    def test_valid_get_sets_security_headers_and_valid_post_succeeds(self):
        get_resp = self.client.get(
            "/",
            headers={"Host": self.HOST, **self._auth_header()},
            environ_base=self._environ(),
        )
        self.assertEqual(get_resp.status_code, 200)
        self.assertEqual(get_resp.headers.get("Cache-Control"), "no-store")
        self.assertEqual(get_resp.headers.get("X-Frame-Options"), "DENY")
        self.assertEqual(get_resp.headers.get("X-Content-Type-Options"), "nosniff")

        post_resp = self.client.post(
            "/alerts",
            data={"commodity": "gas", "name": "Allowed", "threshold": "0.4000", "email_to": "a@example.com"},
            headers={"Host": self.HOST, "Origin": self.ORIGIN, **self._auth_header()},
            environ_base=self._environ(),
        )
        self.assertEqual(post_resp.status_code, 302)
        self.assertIn("commodity=gas", post_resp.location)


if __name__ == "__main__":
    unittest.main()
