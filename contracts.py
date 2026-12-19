"""Current supply contracts and Gmail renewal reminders."""

import math
import re
import sqlite3
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import date

COMMODITY_LABELS = {
    "electricity": ("Electricity", "kWh"),
    "gas": ("Natural gas", "Ccf"),
}
DEFAULT_LEAD_DAYS = 60

EMAIL_PATTERN = re.compile(
    r"[A-Za-z0-9!#$%&'*+/=?^_`{}|~.-]+@"
    r"(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.)+"
    r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS supply_contracts (
    commodity TEXT PRIMARY KEY CHECK (commodity IN ('electricity', 'gas')),
    supplier TEXT NOT NULL,
    rate REAL NOT NULL CHECK (rate > 0),
    annual_usage REAL CHECK (annual_usage > 0),
    end_date TEXT NOT NULL,
    email_to TEXT NOT NULL,
    lead_days INTEGER NOT NULL CHECK (lead_days BETWEEN 0 AND 365)
);

CREATE TABLE IF NOT EXISTS contract_renewal_reminders (
    commodity TEXT NOT NULL CHECK (commodity IN ('electricity', 'gas')),
    end_date TEXT NOT NULL,
    sent_on TEXT NOT NULL,
    PRIMARY KEY (commodity, end_date)
);
"""


@contextmanager
def _connect(db_path) -> Iterator[sqlite3.Connection]:
    connection = sqlite3.connect(db_path, timeout=30)
    try:
        connection.row_factory = sqlite3.Row
        connection.executescript(SCHEMA)
        yield connection
    finally:
        connection.close()


def _validate_commodity(commodity: str) -> None:
    if commodity not in COMMODITY_LABELS:
        raise ValueError("Choose electricity or natural gas.")


def _positive_number(value, label: str) -> float:
    try:
        parsed = float(str(value))
    except (ValueError, OverflowError) as exc:
        raise ValueError(f"Enter a positive {label}.") from exc
    if not math.isfinite(parsed) or parsed <= 0:
        raise ValueError(f"Enter a positive {label}.")
    return parsed


def _contract_date(value) -> str:
    text = str(value).strip()
    try:
        parsed = date.fromisoformat(text)
    except ValueError as exc:
        raise ValueError("Enter an end date in YYYY-MM-DD format.") from exc
    if parsed.isoformat() != text:
        raise ValueError("Enter an end date in YYYY-MM-DD format.")
    return text


def _reminder_email(value) -> str:
    email = str(value or "").strip(" ")
    local, _, _ = email.partition("@")
    if (
        len(email) > 254
        or len(local) > 64
        or local.startswith(".")
        or local.endswith(".")
        or ".." in local
        or not EMAIL_PATTERN.fullmatch(email)
    ):
        raise ValueError("Enter one valid email address for the reminder.")
    return email


def _lead_days(value) -> int:
    text = "" if value is None else str(value).strip()
    if not text:
        return DEFAULT_LEAD_DAYS
    if not re.fullmatch(r"[0-9]{1,3}", text) or int(text) > 365:
        raise ValueError("Enter a reminder lead time from 0 to 365 days.")
    return int(text)


def get_contract(db_path, commodity: str) -> dict | None:
    """Return the current contract for a fuel, if configured."""
    _validate_commodity(commodity)
    with _connect(db_path) as connection:
        row = connection.execute(
            """
            SELECT supplier, rate, annual_usage, end_date, email_to, lead_days
            FROM supply_contracts WHERE commodity = ?
            """,
            (commodity,),
        ).fetchone()
    return dict(row) if row else None


def save_contract(
    db_path,
    commodity: str,
    *,
    supplier,
    rate,
    annual_usage=None,
    end_date,
    email_to,
    lead_days=None,
) -> None:
    """Create or replace the current contract for one fuel."""
    _validate_commodity(commodity)
    supplier = str(supplier or "").strip()
    if not supplier or len(supplier) > 150 or not supplier.isprintable():
        raise ValueError("Enter a supplier name of up to 150 characters.")

    rate = _positive_number(rate, "supply rate")
    annual_usage = (
        _positive_number(annual_usage, "annual usage")
        if annual_usage is not None and str(annual_usage).strip()
        else None
    )
    end_date = _contract_date(end_date)
    email_to = _reminder_email(email_to)
    lead_days = _lead_days(lead_days)

    with _connect(db_path) as connection, connection:
        connection.execute(
            """
            INSERT INTO supply_contracts (
                commodity, supplier, rate, annual_usage, end_date, email_to, lead_days
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(commodity) DO UPDATE SET
                supplier = excluded.supplier,
                rate = excluded.rate,
                annual_usage = excluded.annual_usage,
                end_date = excluded.end_date,
                email_to = excluded.email_to,
                lead_days = excluded.lead_days
            """,
            (commodity, supplier, rate, annual_usage, end_date, email_to, lead_days),
        )


def _send_reminder(connection, commodity: str, today: date, send: Callable) -> str:
    contract = connection.execute(
        "SELECT * FROM supply_contracts WHERE commodity = ?", (commodity,)
    ).fetchone()
    if contract is None:
        return "no_contract"

    end_date = date.fromisoformat(contract["end_date"])
    remaining = (end_date - today).days
    if not 0 <= remaining <= contract["lead_days"]:
        return "not_due"
    if connection.execute(
        "SELECT 1 FROM contract_renewal_reminders WHERE commodity = ? AND end_date = ?",
        (commodity, contract["end_date"]),
    ).fetchone():
        return "already_sent"

    label, unit = COMMODITY_LABELS[commodity]
    subject = f"Apples to Apples: {label.lower()} contract renewal reminder"
    body = (
        f"Your {label.lower()} supply contract with {contract['supplier']} "
        f"ends on {end_date.isoformat()}.\n"
        f"Current supply rate: ${contract['rate']:.4f}/{unit}\n\n"
        "Review your supplier's renewal offer and compare other rates in Apples to Apples."
    )
    try:
        send(contract["email_to"], subject, body)
    except Exception:
        # Error text from an SMTP provider may contain account or recipient details.
        return "failed"
    connection.execute(
        """
        INSERT INTO contract_renewal_reminders (commodity, end_date, sent_on)
        VALUES (?, ?, ?)
        """,
        (commodity, contract["end_date"], today.isoformat()),
    )
    return "sent"


def send_due_reminders(
    db_path, today: date, send: Callable[[str, str, str], None]
) -> dict[str, str]:
    """Send once per fuel and end date, from the lead date through expiration.

    A missed lead-date run catches up on the next eligible day. Expired
    contracts are skipped. The callback raises on delivery failure, leaving the
    reminder eligible to retry. A crash after SMTP accepts the message and before
    SQLite commits can result in a duplicate the next time the job runs.
    """
    results = {}
    with _connect(db_path) as connection:
        for commodity in COMMODITY_LABELS:
            with connection:
                # Reserve the write transaction before checking reminder state
                # so overlapping scanner runs cannot send the same reminder.
                connection.execute("BEGIN IMMEDIATE")
                results[commodity] = _send_reminder(connection, commodity, today, send)
    return results
