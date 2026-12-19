import csv
import json
import sqlite3
from datetime import datetime
from html import escape
from unittest.mock import Mock

import pytest

from apples_v2 import extract_rows, load_alerts, main, qualifies_for_alert
from market import SOURCE_URLS, import_electric_history, read_market, record_market


def dialog(label, detail):
    handler = f'showTextInDialog("Offer Details",{json.dumps(detail)})'
    return f'<a onclick="{escape(handler, quote=True)}">{label}</a>'


def listing(unit, rows):
    columns = ["Supplier", f"$/{unit}", "Rate Type", "Term. Length", "Early Term. Fee",
               "Monthly Fee", "Intro. Price", "Promo. Offers"]
    return "<table><thead><tr>" + "".join(f"<th>{col}</th>" for col in columns) + "</tr></thead><tbody>" + (
        "".join("<tr>" + "".join(f"<td>{value}</td>" for value in row) + "</tr>" for row in rows)
    ) + "</tbody></table>"


GAS = (
    "<p>Duke's SSO rate is $1.061 per ccf - Effective December 1, 2026 through January 3, 2027.</p>"
    "<p>Duke's SSO rate was $1.0248 per ccf - Effective November 2, 2026 through November 30, 2026.</p>"
    + listing("Ccf", [
        ("Bundled " + dialog("Offer Details", "Only available to new customers who bundle gas & electric."),
         ".3090", "Fixed", "6 mo", "$0", "$0", "No", "Yes"),
        ("Real " + dialog("Offer Details", "New online customers. Rewards are available."),
         ".4190", "Fixed", "12 mo", "$0", "$0", "No", "No"),
        ("Standalone 9mo " + dialog("Offer Details", "Fixed Price 9-month initial term. Only available to new customers."),
         ".3490", "Fixed", "9 mo", "$0", "$0", "No", "Yes"),
        ("Conflict", ".3990", "Fixed", "12 mo", "$0 " + dialog("details", "You may owe a $100 fee."),
         "$0", "No", "No"),
        ("Ambiguous ETF", ".6890", "Fixed", "12 mo",
         "$0 " + dialog("details", "An early termination fee allows us to secure this low rate for you for the full length of the term. No other fees apply!"),
         "$0", "No", "No"),
        ("Zero ETF", ".4290", "Fixed", "12 mo", "$0 " + dialog("details", "No cancelation fees!"),
         "$0", "No", "No"),
        ("Teaser", ".2950", "Variable", "1 mo", "$0", "$0", "Yes", "No"),
        ("Flat", "0.0000", "Fixed", "12 mo", "$0", "$45", "No", "No"),
        ("Conditional zero", ".2190", "Fixed", "12 mo", "$0 details", "$0", "No", "No"),
    ])
)
ELECTRIC = listing("kWh", [("Utility", ".0940", "Fixed", "12 mo", "$0", "$0", "No", "No")])


def test_accepts_gas_units_and_checks_disclosures():
    with pytest.raises(RuntimeError):
        extract_rows(ELECTRIC, commodity="gas")
    rows = extract_rows(GAS, commodity="gas", exclude_required_bundles=True, with_details=True)
    assert all("sso" not in row["supplier"].lower() and "1.061" not in str(row["price_dollars_per_kwh"]) for row in rows)
    qualified = [row for row in rows if qualifies_for_alert(row)]
    suppliers = [row["supplier"].split(" Offer Details")[0] for row in qualified]
    assert suppliers == ["Real", "Standalone 9mo", "Zero ETF"]
    assert all(name not in suppliers for name in ("Bundled", "Conflict", "Ambiguous ETF", "Teaser", "Flat", "Conditional zero"))
    assert qualified[0]["price_dollars_per_kwh"] == .419
    assert "New online customers" in qualified[0]["eligibility"]
    assert qualified[1]["price_dollars_per_kwh"] == .349
    assert qualified[1]["term_months"] == 9


def seed_old_database(path):
    with sqlite3.connect(path) as db:
        db.execute("""CREATE TABLE alerts (id INTEGER PRIMARY KEY, name TEXT, threshold REAL,
                   email_to TEXT, term_expr TEXT, active INTEGER, created_at TEXT)""")
        db.execute("INSERT INTO alerts VALUES (1,'Electric',.1,'test@example.test','12+',1,'2026-01-01')")


def test_scan_both_migrates_alerts_sends_right_units_and_writes_csv(monkeypatch, tmp_path):
    path = str(tmp_path / "alerts.db")
    seed_old_database(path)
    assert load_alerts(path, "electricity")[0]["name"] == "Electric"
    with sqlite3.connect(path) as db:
        db.execute("""INSERT INTO alerts (id,name,threshold,email_to,term_expr,active,created_at,commodity)
                   VALUES (2,'Gas',.5,'test@example.test','12+',1,'2026-01-01','gas')""")
    monkeypatch.setattr("apples_v2.fetch_html", lambda url, **_: GAS if url == SOURCE_URLS["gas"] else ELECTRIC)
    postgres = Mock(return_value=True)
    monkeypatch.setattr("apples_v2.write_snapshot_to_db", postgres)
    send = Mock()
    monkeypatch.setattr("apples_v2.smtp_sender", lambda _: send)
    electric = tmp_path / "electric.csv"
    gas = tmp_path / "gas.csv"
    monkeypatch.setattr("sys.argv", ["scan", "--commodity", "all", "--alerts-db", path,
                                    "--csv", str(electric), "--gas-csv", str(gas)])
    assert main() == 0
    assert "/kWh" in send.call_args_list[0].args[2]
    assert "/Ccf" in send.call_args_list[1].args[2]
    assert all("Bundled" not in call.args[2] for call in send.call_args_list)
    assert all("Ambiguous ETF" not in call.args[2] for call in send.call_args_list)
    assert [call.args[3] for call in postgres.call_args_list] == ["electricity", "gas"]
    with electric.open() as file:
        assert next(csv.DictReader(file))["price_dollars_per_kwh"] == "0.094"
    with gas.open() as file:
        assert next(csv.DictReader(file))["price_dollars_per_ccf"] == "0.349"
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT alert_id,price FROM alert_history ORDER BY alert_id").fetchall() == [
            (1, .094), (2, .419)
        ]


def test_failed_gas_scan_preserves_electric_and_no_stale_alert(monkeypatch, tmp_path):
    path = str(tmp_path / "alerts.db")

    def fetch(url, **_):
        if url == SOURCE_URLS["gas"]:
            raise RuntimeError("gas source outage")
        return ELECTRIC

    monkeypatch.setattr("apples_v2.fetch_html", fetch)
    monkeypatch.setattr("apples_v2.write_snapshot_to_db", Mock(return_value=True))
    monkeypatch.setattr("sys.argv", ["scan", "--commodity", "all", "--alerts-db", path, "--no-csv"])
    assert main() == 1
    assert read_market(path, "electricity")["offers"][0]["price"] == .094
    assert read_market(path, "gas")["latest_scan"]["status"] == "failed"
    assert not read_market(path, "gas")["offers"]


def test_history_flags_old_electric_and_deduplicates_import(tmp_path):
    path = str(tmp_path / "alerts.db")
    today = datetime.now().isoformat()
    snapshots = [(today, [(12, "Legacy", .095)])]
    import_electric_history(path, snapshots)
    import_electric_history(path, snapshots)
    record_market(path, "electricity", today, "success", [
        {"term_months": 12, "price_dollars_per_kwh": .099, "supplier": "New"}
    ])
    data = read_market(path, "electricity", term_months=12)
    assert {row["legacy"]: row["price"] for row in data["history"]} == {1: .095, 0: .099}
    assert data["latest_scan"]["status"] == "success"
    assert data["offers"][0]["supplier"] == "New"
