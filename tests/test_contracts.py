from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import date
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import Mock

from contracts import get_contract, save_contract, send_due_reminders


class ContractTests(unittest.TestCase):
    def setUp(self):
        work = TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.db_path = Path(work.name) / "alerts.db"

    def save(self, commodity="electricity", **updates):
        fields = {
            "supplier": "Supply Company",
            "rate": "0.0907",
            "annual_usage": "13000",
            "end_date": "2027-12-31",
            "email_to": "owner@example.test",
            "lead_days": "60",
        }
        save_contract(self.db_path, commodity, **(fields | updates))

    def test_new_tables_preserve_old_alerts_and_keep_fuels_separate(self):
        with closing(sqlite3.connect(self.db_path)) as connection, connection:
            connection.execute("CREATE TABLE alerts (name TEXT)")
            connection.execute("INSERT INTO alerts VALUES ('existing electric alert')")

        self.assertIsNone(get_contract(self.db_path, "gas"))
        self.save()
        self.save("gas", rate="0.419", annual_usage="", lead_days="")
        self.assertEqual(get_contract(self.db_path, "electricity")["rate"], 0.0907)
        self.assertEqual(
            get_contract(self.db_path, "gas"),
            {
                "supplier": "Supply Company",
                "rate": 0.419,
                "annual_usage": None,
                "end_date": "2027-12-31",
                "email_to": "owner@example.test",
                "lead_days": 60,
            },
        )
        with closing(sqlite3.connect(self.db_path)) as connection:
            self.assertEqual(
                connection.execute("SELECT name FROM alerts").fetchall(),
                [("existing electric alert",)],
            )

    def test_rejects_bad_inputs_without_replacing_existing_contract(self):
        self.save()
        expected = get_contract(self.db_path, "electricity")
        inputs = (
            {"supplier": ""},
            {"supplier": "Supplier\nB"},
            {"rate": "nan"},
            {"rate": "inf"},
            {"rate": 0},
            {"annual_usage": "-1"},
            {"annual_usage": "junk"},
            {"end_date": "2027-02-29"},
            {"end_date": "20271231"},
            {"email_to": "owner@example.test\nBcc: other@example.test"},
            {"email_to": "a@example.test,b@example.test"},
            {"lead_days": 366},
            {"lead_days": "2.5"},
        )
        for fields in inputs:
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                self.save(**fields)
        with self.assertRaises(ValueError):
            self.save("unknown")
        self.assertEqual(get_contract(self.db_path, "electricity"), expected)

    def test_reminder_window_and_fuel_specific_message(self):
        self.save("gas", rate="0.419")
        send = Mock()
        early = send_due_reminders(self.db_path, date(2027, 10, 31), send)
        self.assertEqual(early, {"electricity": "no_contract", "gas": "not_due"})
        send.assert_not_called()

        # The nominal lead date was November 1.
        self.assertEqual(
            send_due_reminders(self.db_path, date(2027, 11, 2), send)["gas"],
            "sent",
        )
        recipient, subject, body = send.call_args.args
        self.assertEqual(recipient, "owner@example.test")
        self.assertIn("natural gas", subject)
        self.assertIn("$0.4190/Ccf", body)
        self.assertIn("2027-12-31", body)

    def test_expiration_day_is_eligible_and_expired_contract_is_skipped(self):
        self.save(lead_days=0)
        self.save("gas", end_date="2027-12-30")
        send = Mock()
        result = send_due_reminders(self.db_path, date(2027, 12, 31), send)
        self.assertEqual(result, {"electricity": "sent", "gas": "not_due"})
        self.assertIn("$0.0907/kWh", send.call_args.args[2])

    def test_retries_failure_and_leaves_other_fuel_independent(self):
        self.save()
        self.save("gas")
        send = Mock(side_effect=[RuntimeError("private provider data"), None, None])

        result = send_due_reminders(self.db_path, date(2027, 11, 1), send)
        self.assertEqual(result, {"electricity": "failed", "gas": "sent"})
        result = send_due_reminders(self.db_path, date(2027, 11, 2), send)
        self.assertEqual(result, {"electricity": "sent", "gas": "already_sent"})
        self.assertEqual(send.call_count, 3)

    def test_edit_with_same_end_date_does_not_resend(self):
        self.save()
        send = Mock()
        send_due_reminders(self.db_path, date(2027, 11, 1), send)

        self.save(supplier="Another Company", email_to="new@example.test", lead_days=70)
        result = send_due_reminders(self.db_path, date(2027, 11, 1), send)
        self.assertEqual(result["electricity"], "already_sent")
        self.assertEqual(send.call_count, 1)

        self.save(end_date=date(2028, 1, 1), lead_days=70)
        result = send_due_reminders(self.db_path, date(2027, 11, 1), send)
        self.assertEqual(result["electricity"], "sent")
        self.assertEqual(send.call_count, 2)

    def test_two_overlapping_runs_send_only_once(self):
        self.save()
        callback_entered = Event()
        callback_can_finish = Event()
        callback_ran = Mock()

        def send(*args):
            callback_ran(*args)
            callback_entered.set()
            if not callback_can_finish.wait(3):
                raise RuntimeError("Test timed out")

        with ThreadPoolExecutor(2) as workers:
            first = workers.submit(send_due_reminders, self.db_path, date(2027, 11, 1), send)
            try:
                self.assertTrue(callback_entered.wait(3))
                second = workers.submit(send_due_reminders, self.db_path, date(2027, 11, 1), send)
            finally:
                callback_can_finish.set()
            self.assertEqual(first.result(5)["electricity"], "sent")
            self.assertEqual(second.result(5)["electricity"], "already_sent")
        self.assertEqual(callback_ran.call_count, 1)


if __name__ == "__main__":
    unittest.main()
