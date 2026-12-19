"""User-facing Flask flows for both commodities."""
import gc
import importlib
import os
import smtplib
import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from market import import_electric_history, record_market


class DashboardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Importing the production module initializes the selected database.
        with tempfile.TemporaryDirectory() as directory:
            with patch.dict(os.environ, {"ALERTS_DB": str(Path(directory) / "startup.sqlite")}):
                cls.dashboard = importlib.import_module("app")
            gc.collect()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.addCleanup(gc.collect)
        self.db = str(Path(self.temp.name) / "test.sqlite")
        self.dashboard.ensure_alerts_schema(self.db)
        self.dashboard.app.config.update(TESTING=True, ALERTS_DB=self.db)
        self.client = self.dashboard.app.test_client()

    def landing(self, commodity="electricity", **params):
        return self.client.get("/", query_string={"commodity": commodity, **params}).get_data(as_text=True)

    def create_alert(self, commodity, name, threshold="0.4000"):
        response = self.client.post("/alerts", data={
            "commodity": commodity, "name": name, "threshold": threshold,
            "email_to": "test@example.com", "term_expr": "12+", "active": "on",
        })
        self.assertEqual(response.status_code, 302)
        with closing(sqlite3.connect(self.db)) as connection, connection:
            return connection.execute("SELECT id FROM alerts WHERE name=?", (name,)).fetchone()[0]

    def offer(self, supplier, price, term, details_url=None, eligibility=None):
        return {
            "supplier": supplier, "price_dollars_per_kwh": price, "term_months": term,
            "details_url": details_url, "eligibility": eligibility,
        }

    def test_empty_dashboard_and_bad_fuel(self):
        self.assertIn("Awaiting first scan", self.landing("gas"))
        self.assertIn("Natural gas rates", self.landing("gas"))
        self.assertIn("Electricity rates", self.client.get("/").get_data(as_text=True))
        self.assertEqual(self.client.get("/?commodity=water").status_code, 404)

    def test_alert_crud_and_units(self):
        electric_id = self.create_alert("electricity", "Electric plan", "0.0900")
        gas_id = self.create_alert("gas", "Gas plan")
        page = self.landing("gas")
        self.assertIn("Gas plan", page)
        self.assertIn("0.4000 $/Ccf", page)
        self.assertNotIn("Electric plan", page)
        self.assertIn("0.0900 $/kWh", self.landing())

        self.client.post(f"/alerts/{gas_id}/toggle")
        self.assertIn("Paused", self.landing("gas"))
        self.client.post(f"/alerts/{gas_id}/edit", data={
            "name": "Gas edited", "threshold": "0.4200", "email_to": "test@example.com",
            "term_expr": "6-12", "active": "on",
        })
        self.assertIn("0.4200 $/Ccf", self.landing("gas"))
        self.assertIn("6-12", self.landing("gas"))

        response = self.client.post(f"/alerts/{gas_id}/delete")
        self.assertIn("commodity=gas", response.location)
        self.assertNotIn("Gas edited", self.landing("gas"))
        self.assertEqual(self.client.post(f"/alerts/{electric_id}/toggle").status_code, 302)

    def test_gas_test_email_and_filtered_history(self):
        electric_id = self.create_alert("electricity", "Electric rule", "0.0900")
        gas_id = self.create_alert("gas", "Gas rule")
        with patch.object(self.dashboard, "get_smtp_config", return_value={"host": "smtp.test", "from": "saved@test.com"}), \
             patch.object(self.dashboard, "send_email_alert") as send:
            response = self.client.post(f"/alerts/{gas_id}/test")
            self.assertIn("commodity=gas", response.location)
            subject, body, _, recipient = send.call_args.args
            self.assertIn("Natural gas", subject)
            self.assertIn("$0.4000/Ccf", body)
            self.assertEqual(recipient, "test@example.com")
        with closing(sqlite3.connect(self.db)) as connection, connection:
            connection.executemany(
                """INSERT INTO alert_history (alert_id, triggered_at, price, supplier, message)
                   VALUES (?, datetime('now'), ?, ?, ?)""",
                [(gas_id, 0.36, "Gas supplier", "gas_trigger"), (electric_id, 0.0801, "Electric supplier", "electric_trigger")],
            )
        history = self.client.get("/history?commodity=gas").get_data(as_text=True)
        self.assertIn("gas_trigger", history)
        self.assertNotIn("electric_trigger", history)
        self.assertIn("0.3600", history)
        other = self.client.get(f"/history?commodity=gas&alert_id={electric_id}").get_data(as_text=True)
        self.assertIn("No matching alerts", other)

    def test_chart_filters_current_offers_and_savings(self):
        now = datetime.now()
        import_electric_history(self.db, [
            ((now - timedelta(days=365)).isoformat(sep=" "), [(12, "Prior", 0.09)]),
        ])
        record_market(self.db, "gas", (now - timedelta(days=3)).isoformat(sep=" "), "success", [
            self.offer("First", .45, 12),
        ])
        record_market(self.db, "gas", (now - timedelta(days=1)).isoformat(sep=" "), "success", [
            self.offer("Two-terms supplier", .39, 6, "javascript:bad()", "New customers only"),
            self.offer("Annual supplier", .40, 12, "https://example.com/terms"),
        ])
        record_market(self.db, "gas", now.isoformat(sep=" "), "error", message="Scan could not reach the source.")
        response = self.client.post("/contracts/gas", data={
            "supplier": "My gas supplier", "rate": ".50", "annual_usage": "600",
            "end_date": (date.today() + timedelta(days=180)).isoformat(),
            "email_to": "test@example.com", "lead_days": "60",
        })
        self.assertIn("commodity=gas", response.location)
        page = self.landing("gas", days=30, term=12)
        self.assertIn("Scan needs attention", page)
        self.assertIn("Scan could not reach the source.", page)
        self.assertIn("Annual supplier", page)
        self.assertIn("New customers only", page)
        self.assertIn("https://example.com/terms", page)
        self.assertNotIn("javascript:bad()", page)
        self.assertIn("+$60.00", page)
        self.assertIn("+$33.00", page)
        self.assertIn('id="rate-chart"', page)
        self.assertIn('"price": 0.45', page)
        self.assertNotIn('"price": 0.39', page)
        self.assertIn('"contract": 0.5', page)
        self.assertIn("Earlier snapshots may include bundles", self.landing(days=0))

    def test_form_validation(self):
        response = self.client.post("/alerts", data={
            "commodity": "gas", "name": "Bad alert", "threshold": "NaN", "email_to": "test@example.com",
        }, follow_redirects=True)
        self.assertIn("Enter a positive rate threshold.", response.get_data(as_text=True))
        self.assertNotIn("Bad alert", self.landing("gas"))

    def test_stale_scan_status(self):
        stale_time = (datetime.now() - timedelta(hours=37)).isoformat(sep=" ")
        record_market(self.db, "electricity", stale_time, "success", [
            self.offer("Steady Power", 0.095, 12),
        ])
        page = self.landing("electricity")
        self.assertIn("Data may be stale", page)
        self.assertIn("Offers from the last successful scan.", page)
        self.assertIn("Steady Power", page)

    def test_electricity_savings_and_contract_edit_clears_usage(self):
        now = datetime.now().isoformat(sep=" ")
        record_market(self.db, "electricity", now, "success", [
            self.offer("Six Month", 0.0900, 6),
            self.offer("Twelve Month", 0.0950, 12),
        ])
        end_date = (date.today() + timedelta(days=120)).isoformat()
        response = self.client.post("/contracts/electricity", data={
            "supplier": "Current Electric", "rate": "0.1100", "annual_usage": "12000",
            "end_date": end_date, "email_to": "test@example.com", "lead_days": "60",
        })
        self.assertEqual(response.status_code, 302)
        page = self.landing("electricity")
        self.assertIn("Current Electric", page)
        self.assertIn("+$180.00", page)
        self.assertIn("+$120.00", page)

        new_end = (date.today() + timedelta(days=200)).isoformat()
        response = self.client.post("/contracts/electricity", data={
            "supplier": "Edited Electric", "rate": "0.1050", "annual_usage": "",
            "end_date": new_end, "email_to": "edited@example.com", "lead_days": "45",
        })
        self.assertEqual(response.status_code, 302)
        updated = self.landing("electricity")
        self.assertIn("Edited Electric", updated)
        self.assertIn(new_end, updated)
        self.assertIn("edited@example.com", updated)
        self.assertIn('value="45"', updated)
        self.assertNotIn("Savings<br>estimate", updated)

    def test_test_alert_handles_smtp_exception(self):
        gas_id = self.create_alert("gas", "SMTP failure rule")
        with patch.object(self.dashboard, "get_smtp_config", return_value={"host": "smtp.test", "from": "saved@test.com"}), \
             patch.object(self.dashboard, "send_email_alert", side_effect=smtplib.SMTPAuthenticationError(535, b"bad auth")):
            response = self.client.post(f"/alerts/{gas_id}/test", follow_redirects=True)
        self.assertEqual(response.status_code, 200)
        self.assertIn("Could not send the test email. Check the mail configuration.", response.get_data(as_text=True))


if __name__ == "__main__":
    unittest.main()
