#!/usr/bin/env python3
import math
import os
import smtplib
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from email.headerregistry import Address
from urllib.parse import urlsplit

from flask import Flask, abort, flash, redirect, render_template, request, url_for

from apples_v2 import ensure_alerts_schema, load_dotenv, parse_term_expression
from apples_v2 import send_email_alert as send_smtp_email
from contracts import get_contract, save_contract
from market import read_market

load_dotenv()

FUELS = {
    "electricity": {"label": "Electricity", "unit": "$/kWh", "quantity": "kWh", "example": "0.0900"},
    "gas": {"label": "Natural gas", "unit": "$/Ccf", "quantity": "Ccf", "example": "0.4000"},
}
CHART_RANGES = {30: "30 days", 90: "90 days", 365: "1 year", 0: "All time"}
app = Flask(__name__)
app.config.update(
    SECRET_KEY=os.environ.get("FLASK_SECRET_KEY", "dev"),
    ALERTS_DB=os.environ.get("ALERTS_DB", "alerts.db"),
    SESSION_COOKIE_SAMESITE="Lax",
)
ensure_alerts_schema(app.config["ALERTS_DB"])


def db_path():
    return app.config["ALERTS_DB"]


def get_db():
    connection = sqlite3.connect(db_path())
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    return connection


def selected_fuel(value=None):
    if value is None:
        value = request.args.get("commodity", "electricity")
    if value not in FUELS:
        abort(404)
    return value


def dashboard_url(commodity, section=None):
    return url_for("index", commodity=commodity, _anchor=section)


def valid_email(value):
    if not 0 < len(value) <= 254 or any(char.isspace() for char in value):
        return False
    try:
        address = Address(addr_spec=value)
    except (TypeError, ValueError):
        return False
    return bool(address.username and address.domain)


def safe_link(value):
    if not value:
        return None
    try:
        parsed = urlsplit(value)
    except ValueError:
        return None
    return value if parsed.scheme in {"http", "https"} and parsed.netloc else None


def display_savings(offer, contract):
    if not contract or contract["annual_usage"] is None:
        return None
    try:
        rate = Decimal(str(contract["rate"]))
        future_rate = Decimal(str(offer["price"]))
        annual_usage = Decimal(str(contract["annual_usage"]))
        term = min(int(offer["term_months"]), 12)
        return (rate - future_rate) * annual_usage * term / 12
    except (InvalidOperation, TypeError, ValueError):
        return None


def scan_state(scan):
    if not scan:
        return "waiting"
    if str(scan["status"]).lower() not in {"success", "ok", "complete"}:
        return "attention"
    try:
        observed = datetime.fromisoformat(scan["observed_at"])
    except (TypeError, ValueError):
        return "attention"
    if datetime.now(observed.tzinfo) - observed > timedelta(hours=36):
        return "stale"
    return "current"


@app.get("/")
def index():
    commodity = selected_fuel()
    days = request.args.get("days", default=90, type=int)
    if days not in CHART_RANGES:
        days = 90
    term_months = request.args.get("term", type=int)
    if term_months is not None and not 1 <= term_months <= 120:
        term_months = None
    market = read_market(db_path(), commodity, days=days, term_months=term_months)
    contract = get_contract(db_path(), commodity)
    offers = [
        dict(offer, details_url=safe_link(offer.get("details_url")), savings=display_savings(offer, contract))
        for offer in market["offers"]
    ]
    with closing(get_db()) as connection:
        alerts = connection.execute(
            """SELECT id, name, threshold, email_to, term_expr, active, created_at
               FROM alerts WHERE commodity = ? ORDER BY id DESC""",
            (commodity,),
        ).fetchall()
    return render_template(
        "index.html", commodity=commodity, fuel=FUELS[commodity], fuels=FUELS, contract=contract,
        alerts=alerts, offers=offers, scan=market["latest_scan"], status=scan_state(market["latest_scan"]),
        source_url=safe_link(market["source_url"]), chart=market["history"], terms=market["terms"],
        latest_success_at=market.get("latest_success_at"),
        days=days, chart_ranges=CHART_RANGES, term_months=term_months,
        default_recipient=os.environ.get("ALERT_SMTP_FROM", ""),
    )


def get_smtp_config():
    return {
        "host": os.environ.get("ALERT_SMTP_HOST"),
        "port": int(os.environ.get("ALERT_SMTP_PORT", "587")),
        "user": os.environ.get("ALERT_SMTP_USER"),
        "password": os.environ.get("ALERT_SMTP_PASS"),
        "from": os.environ.get("ALERT_SMTP_FROM"),
        "starttls": os.environ.get("ALERT_SMTP_STARTTLS", "1").lower() not in {"0", "false", "no"},
    }


def send_email_alert(subject, body, smtp_cfg, mail_to):
    send_smtp_email(
        subject=subject, body=body, smtp_host=smtp_cfg["host"], smtp_port=smtp_cfg["port"],
        smtp_user=smtp_cfg["user"], smtp_pass=smtp_cfg["password"], smtp_from=smtp_cfg["from"],
        smtp_to=mail_to, starttls=smtp_cfg["starttls"],
    )


def alert_fields():
    name = request.form.get("name", "").strip()
    recipient = request.form.get("email_to", "").strip()
    term_expr = request.form.get("term_expr", "").strip()
    if not name or len(name) > 100 or not name.isprintable() or not valid_email(recipient):
        raise ValueError("Enter a name and a valid email address.")
    try:
        threshold = float(request.form.get("threshold", ""))
    except ValueError:
        raise ValueError("Enter a positive rate threshold.") from None
    if not math.isfinite(threshold) or threshold <= 0:
        raise ValueError("Enter a positive rate threshold.")
    try:
        minimum, maximum = parse_term_expression(term_expr)
        if any(bound is not None and not math.isfinite(bound) for bound in (minimum, maximum)):
            raise ValueError
        if minimum is not None and maximum is not None and maximum < minimum:
            raise ValueError
    except ValueError:
        raise ValueError("Enter a valid term, such as 12+, 12-24, or 3.") from None
    active = int(request.form.get("active") == "on")
    return name, threshold, recipient, term_expr or None, active


@app.post("/alerts")
def create_alert():
    commodity = selected_fuel(request.form.get("commodity", "electricity"))
    try:
        fields = alert_fields()
    except ValueError as exc:
        flash(str(exc), "error")
        return redirect(dashboard_url(commodity, "alerts"))
    with closing(get_db()) as connection, connection:
        connection.execute(
            """INSERT INTO alerts (name, threshold, email_to, term_expr, active, created_at, commodity)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (*fields, datetime.now().isoformat(sep=" ", timespec="seconds"), commodity),
        )
    flash("Alert created.", "success")
    return redirect(dashboard_url(commodity, "alerts"))


def get_alert(connection, alert_id):
    return connection.execute("SELECT * FROM alerts WHERE id = ?", (alert_id,)).fetchone()


@app.post("/alerts/<int:alert_id>/edit")
def edit_alert(alert_id):
    with closing(get_db()) as connection, connection:
        alert = get_alert(connection, alert_id)
        if alert is None:
            abort(404)
        try:
            fields = alert_fields()
        except ValueError as exc:
            flash(str(exc), "error")
        else:
            connection.execute(
                """UPDATE alerts SET name=?, threshold=?, email_to=?, term_expr=?, active=?
                   WHERE id=?""",
                (*fields, alert_id),
            )
            flash("Alert updated.", "success")
    return redirect(dashboard_url(alert["commodity"], "alerts"))


@app.post("/alerts/<int:alert_id>/test")
def test_alert(alert_id):
    with closing(get_db()) as connection:
        alert = get_alert(connection, alert_id)
    if alert is None:
        abort(404)
    fuel = FUELS[alert["commodity"]]
    smtp_cfg = get_smtp_config()
    if not smtp_cfg["host"] or not smtp_cfg["from"]:
        flash("Configure email delivery before sending a test message.", "error")
        return redirect(dashboard_url(alert["commodity"], "alerts"))
    subject = f"Test alert: {fuel['label']} • {alert['name']}"
    body = (
        "This is a test alert from Apples to Apples.\n"
        f"Fuel: {fuel['label']}\n"
        f"Threshold: ${alert['threshold']:.4f}/{fuel['quantity']}\n"
        f"Term: {alert['term_expr'] or 'Any term'}\n"
    )
    try:
        send_email_alert(subject, body, smtp_cfg, alert["email_to"])
    except (OSError, smtplib.SMTPException, ValueError):
        app.logger.warning("Alert test failed for alert %s", alert_id)
        flash("Could not send the test email. Check the mail configuration.", "error")
    else:
        flash("Test email sent.", "success")
    return redirect(dashboard_url(alert["commodity"], "alerts"))


@app.post("/alerts/<int:alert_id>/toggle")
def toggle_alert(alert_id):
    with closing(get_db()) as connection, connection:
        alert = get_alert(connection, alert_id)
        if alert is None:
            abort(404)
        connection.execute("UPDATE alerts SET active = NOT active WHERE id = ?", (alert_id,))
    flash("Alert updated.", "success")
    return redirect(dashboard_url(alert["commodity"], "alerts"))


@app.post("/alerts/<int:alert_id>/delete")
def delete_alert(alert_id):
    with closing(get_db()) as connection, connection:
        alert = get_alert(connection, alert_id)
        if alert is None:
            abort(404)
        connection.execute("DELETE FROM alert_history WHERE alert_id = ?", (alert_id,))
        connection.execute("DELETE FROM alerts WHERE id = ?", (alert_id,))
    flash("Alert deleted.", "success")
    return redirect(dashboard_url(alert["commodity"], "alerts"))


@app.post("/contracts/<commodity>")
def put_contract(commodity):
    commodity = selected_fuel(commodity)
    fields = {name: request.form.get(name, "").strip() for name in
              ("supplier", "rate", "annual_usage", "end_date", "email_to", "lead_days")}
    try:
        save_contract(db_path(), commodity, **fields)
    except ValueError as exc:
        flash(str(exc), "error")
    else:
        flash("Contract saved.", "success")
    return redirect(dashboard_url(commodity, "contract"))


@app.get("/history")
def history():
    commodity = selected_fuel()
    alert_id = request.args.get("alert_id", type=int)
    with closing(get_db()) as connection:
        rows = connection.execute(
            """SELECT h.triggered_at, h.price, h.term_months, h.supplier, h.message, a.name
               FROM alert_history h JOIN alerts a ON a.id = h.alert_id
               WHERE a.commodity = ? AND (? IS NULL OR h.alert_id = ?)
               ORDER BY h.triggered_at DESC, h.id DESC LIMIT 200""",
            (commodity, alert_id, alert_id),
        ).fetchall()
        alerts = connection.execute(
            "SELECT id, name FROM alerts WHERE commodity = ? ORDER BY name", (commodity,),
        ).fetchall()
    return render_template(
        "history.html", rows=rows, alerts=alerts, selected_alert_id=alert_id,
        commodity=commodity, fuel=FUELS[commodity], fuels=FUELS,
    )


if __name__ == "__main__":
    app.run(host=os.environ.get("HOST", "127.0.0.1"), port=int(os.environ.get("PORT", "5000")))
