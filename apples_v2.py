#!/usr/bin/env python3
"""
Ohio Apples to Apples scraper — v2
Filters out ANY offer that is variable-rate OR has a non-zero monthly fee OR a non-zero early termination fee.
Finds the lowest qualifying electric rate at run time and appends a snapshot to CSV.

Usage examples:
  python apples_v2.py
  python apples_v2.py --insecure
  python apples_v2.py --csv "C:\\Users\\evanx\\Desktop\\rates_v2.csv"
"""

import sys
import os
import re
import csv
import time
import argparse
from contextlib import closing
import json
from html import unescape
import smtplib
import ssl
import sqlite3
from email.message import EmailMessage
from datetime import datetime
from urllib.parse import urljoin, urlsplit

import requests
from bs4 import BeautifulSoup
from contracts import send_due_reminders
from market import RATE_UNITS, SOURCE_URLS, record_market
try:
    import psycopg2
except Exception:
    psycopg2 = None

try:
    import urllib3
except Exception:
    urllib3 = None

DEFAULT_URL = SOURCE_URLS["electricity"]
DEFAULT_DBNAME = "apples_db"
DEFAULT_DBHOST = "localhost"
DEFAULT_DBPORT = "5432"

def load_dotenv(path: str = ".env") -> None:
    if not os.path.exists(path):
        return
    with open(path, "r", encoding="utf-8") as f:
        for raw in f:
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            key = key.strip()
            val = val.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = val


load_dotenv()

# ---------- HTTP ----------
def fetch_html(url: str, retries: int = 3, timeout: int = 25, verify: bool = True) -> str:
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/124.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Referer": "https://energychoice.ohio.gov/",
    }
    last_err = None
    for _ in range(retries):
        try:
            r = requests.get(url, headers=headers, timeout=timeout, verify=verify)
            r.raise_for_status()
            return r.text
        except Exception as e:
            last_err = e
            time.sleep(1.5)
    raise RuntimeError(f"Failed to fetch {url}: {last_err}")

# ---------- parsing helpers ----------
def norm_header(txt: str) -> str:
    t = re.sub(r"\s+", " ", txt.strip().lower())
    mapping = {
        "click to compare": "compare",
        "compare": "compare",
        "supplier": "supplier",
        "company": "supplier",
        "$/kwh": "price",
        "price": "price",
        "rate type": "rate_type",
        "renew. content": "renewable",
        "renewable content": "renewable",
        "intro. price": "intro_price",
        "intro price": "intro_price",
        "term. length": "term",
        "term length": "term",
        "early term. fee": "etf",
        "early termination fee": "etf",
        "monthly fee": "monthly_fee",
        "promo. offers": "promo",
        "promo offers": "promo",
    }
    return mapping.get(t, t)

def parse_dollars_per_kwh(s: str):
    if not s:
        return None
    m = re.fullmatch(r"\s*\$?\s*(\d+(?:\.\d+)?|\.\d+)\s*", s.replace(",", ""))
    return float(m.group(1)) if m else None

def parse_term_months(s: str):
    if not s:
        return None
    m = re.search(r"(\d+)", s)
    return int(m.group(1)) if m else None

def parse_money_to_float(s: str):
    """Return a float dollar amount if clearly numeric, else None.
    Handles "$0", "$0.00", "0", "0.00", etc. If it contains any non-numeric besides symbols, try to parse first number.
    """
    if not s:
        return None
    s = s.strip()
    # common placeholders meaning zero or none
    if s in {"—", "-", "n/a", "na", "none", "no", "not applicable"}:
        return None  # unknown, treat as disqualifying later
    m = re.search(r"(-?\d+(?:\.\d+)?)", s.replace(",", ""))
    return float(m.group(1)) if m else None

def find_offers_table(soup: BeautifulSoup, commodity="electricity"):
    # Prefer a table that contains both Supplier and $/kWh headers
    for tbl in soup.select("table"):
        labels = [th.get_text(" ", strip=True) for th in tbl.select("thead th")]
        if not labels:
            first = tbl.find("tr")
            if first:
                labels = [x.get_text(" ", strip=True) for x in first.find_all(["th", "td"])]
        unit_label = "$/" + RATE_UNITS[commodity].casefold()
        headers = ["price" if unit_label in label.casefold().replace(" ", "") else norm_header(label)
                   for label in labels]
        if "supplier" in headers and any(unit_label in label.casefold().replace(" ", "") for label in labels):
            return tbl, headers
    return None, []

# PUCO puts offer and promotion details in dialog text as well as visible cells.
BUNDLE_REQUIREMENT = re.compile(
    r"\b(?:only\s+(?:available|offered|valid)|must|required|requires?|contingent\s+on)"
    r"\b[^.!?]{0,110}\b(?:bundl(?:e[ds]?|ing)|dual[-\s]+fuel)\b"
    r"|\b(?:bundl(?:e[ds]?|ing)|dual[-\s]+fuel)\b[^.!?]{0,80}\b(?:is\s+required|only)\b"
    r"|\b(?:fixed[-\s]+rate\s+bundle|dual[-\s]+fuel\s+(?:plan|offer|bundle))\b"
    r"|\b(?:must|required\s+to)\s+(?:also\s+)?(?:enroll|sign\s+up|purchase|take)"
    r"\b[^.!?]{0,90}\b(?:gas\s*(?:&|and|\+|/)\s*electric(?:ity)?"
    r"|electric(?:ity)?\s*(?:&|and|\+|/)\s*(?:natural\s+)?gas)\b",
    re.IGNORECASE,
)


def detail_dialogs(element):
    if element is None:
        return []
    details = []
    for link in element.select("a[onclick]"):
        match = re.search(r'showTextInDialog\(\s*"[^"]*"\s*,\s*("(?:[^"\\]|\\.)*")', link["onclick"])
        if match:
            try:
                value = json.loads(match[1])
            except ValueError:
                value = match[1][1:-1].replace(r"\u0026", "&")
            details.append(BeautifulSoup(unescape(value), "lxml").get_text(" ", strip=True))
    return details


def requires_bundle(offer_row) -> bool:
    details = [offer_row.get_text(" ", strip=True), *detail_dialogs(offer_row)]
    return any(
        BUNDLE_REQUIREMENT.search(
            re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", unescape(text.replace(r"\u0026", "&"))))
        )
        for text in details
    )


def extract_rows(html: str, *, exclude_required_bundles: bool = False,
                 commodity="electricity", source_url=None, with_details=False):
    soup = BeautifulSoup(html, "lxml")
    tbl, headers = find_offers_table(soup, commodity)
    if not tbl:
        raise RuntimeError("Could not locate the offers table on the page.")

    idx = {name: i for i, name in enumerate(headers)}
    trs = tbl.select("tbody tr") or tbl.find_all("tr")
    rows = []

    for tr in trs:
        tds = tr.find_all("td")
        if not tds or (exclude_required_bundles and requires_bundle(tr)):
            continue

        # pad for missing cells
        cells = tds + [None] * max(0, len(headers) - len(tds))

        # supplier
        supplier_cell = cells[idx.get("supplier", 0)]
        supplier = ""
        if supplier_cell:
            span = supplier_cell.find("span", class_="retail-title")
            supplier = span.get_text(" ", strip=True) if span else supplier_cell.get_text(" ", strip=True)

        # price
        price_cell = cells[idx.get("price", 0)]
        price = parse_dollars_per_kwh(price_cell.get_text(" ", strip=True) if price_cell else "")

        if not supplier or price is None:
            # probably a spacer or non-offer row
            continue

        rate_type = cells[idx["rate_type"]].get_text(" ", strip=True) if "rate_type" in idx and cells[idx["rate_type"]] else ""
        term = parse_term_months(cells[idx["term"]].get_text(" ", strip=True)) if "term" in idx and cells[idx["term"]] else None
        etf_str = cells[idx["etf"]].get_text(" ", strip=True) if "etf" in idx and cells[idx["etf"]] else ""
        monthly_fee_str = cells[idx["monthly_fee"]].get_text(" ", strip=True) if "monthly_fee" in idx and cells[idx["monthly_fee"]] else ""
        renewable = cells[idx["renewable"]].get_text(" ", strip=True) if "renewable" in idx and cells[idx["renewable"]] else ""
        promo = cells[idx["promo"]].get_text(" ", strip=True) if "promo" in idx and cells[idx["promo"]] else ""
        intro_price = cells[idx["intro_price"]].get_text(" ", strip=True) if "intro_price" in idx and cells[idx["intro_price"]] else ""

        etf_amt = parse_money_to_float(etf_str)
        monthly_fee_amt = parse_money_to_float(monthly_fee_str)

        row = {
            "supplier": supplier,
            "price_dollars_per_kwh": price,
            "rate_type": rate_type,
            "term_months": term,
            "etf": etf_str,
            "etf_amount": etf_amt,
            "monthly_fee": monthly_fee_str,
            "monthly_fee_amount": monthly_fee_amt,
            "renewable": renewable,
            "promo": promo,
            "intro_price": intro_price,
        }
        if with_details:
            links = supplier_cell.find_all("a", href=True) if supplier_cell else []
            sign_up = next((link["href"] for link in links if link.get_text(strip=True) == "Sign Up"), "")
            link_url = urljoin(source_url or SOURCE_URLS[commodity], sign_up)
            row["details_url"] = link_url if urlsplit(link_url).scheme in {"http", "https"} else SOURCE_URLS[commodity]
            row["eligibility"] = " ".join(detail_dialogs(supplier_cell))
            row["fee_details"] = [
                detail_dialogs(cells[idx[column]]) if column in idx else []
                for column in ("etf", "monthly_fee")
            ]
        rows.append(row)
    return rows

def qualifies_v2(row: dict) -> bool:
    """Return True if offer is Fixed (not Variable), Monthly Fee == 0, and Early Termination Fee == 0.
    If fee fields can't be parsed (None), treat as NOT qualifying to be safe.
    """
    rate = (row.get("rate_type") or "").lower()
    if rate.startswith("variable"):
        return False
    # Only accept explicit zeros
    etf_amt = row.get("etf_amount")
    monthly_amt = row.get("monthly_fee_amount")
    return (etf_amt == 0.0) and (monthly_amt == 0.0)


def qualifies_for_alert(row):
    if (not qualifies_v2(row) or row["rate_type"].casefold() != "fixed"
            or row["price_dollars_per_kwh"] <= 0 or not row["term_months"]
            or row["intro_price"].casefold().startswith("yes")):
        return False
    for label, details in zip((row["etf"], row["monthly_fee"]), row["fee_details"]):
        if "details" not in label.casefold():
            continue
        if not details:
            return False
        for detail in details:
            if any(float(value.replace(",", "")) > 0
                   for value in re.findall(r"\$\s*([\d,]+(?:\.\d+)?)", detail)):
                return False
            if not re.search(
                r"\$\s*0(?:\.0+)?(?![.\d])"
                r"|\b(?:no|zero|without\s+(?:a|any))\s+(?:(?!other\b)\w+\s+){0,4}(?:fees?|penalt(?:y|ies)|charges?)\b"
                r"|\bwaiv(?:e[ds]?|er)\b",
                detail,
                re.IGNORECASE,
            ):
                return False
    return True

def choose_lowest(rows):
    filtered = [r for r in rows if r.get("price_dollars_per_kwh") is not None and qualifies_v2(r)]
    if not filtered:
        return None
    # sort by price asc, then by longer term desc
    return min(filtered, key=lambda r: (r["price_dollars_per_kwh"], -(r["term_months"] or -1)))

def choose_lowest_per_term(rows):
    filtered = [r for r in rows if r.get("price_dollars_per_kwh") is not None and qualifies_v2(r)]
    by_term = {}
    for row in filtered:
        term = row.get("term_months")
        if term is None:
            continue
        best = by_term.get(term)
        if best is None:
            by_term[term] = row
            continue
        if (row["price_dollars_per_kwh"], row.get("supplier", "")) < (
            best["price_dollars_per_kwh"],
            best.get("supplier", ""),
        ):
            by_term[term] = row
    return [by_term[term] for term in sorted(by_term)]

def _db_dsn_from_env() -> str | None:
    dsn = os.environ.get("APPLES_DB_DSN")
    if dsn:
        return dsn
    if not os.environ.get("PGUSER") or not os.environ.get("PGPASSWORD"):
        return None
    host = os.environ.get("PGHOST", DEFAULT_DBHOST)
    port = os.environ.get("PGPORT", DEFAULT_DBPORT)
    dbname = os.environ.get("PGDATABASE", DEFAULT_DBNAME)
    user = os.environ.get("PGUSER")
    password = os.environ.get("PGPASSWORD")
    return f"host={host} port={port} dbname={dbname} user={user} password={password}"

def write_snapshot_to_db(rows: list[dict], snapshot_ts: str, url: str,
                         commodity="electricity") -> bool:
    if psycopg2 is None:
        print("Warning: psycopg2 not available; skipping DB insert.", file=sys.stderr)
        return False
    dsn = _db_dsn_from_env()
    if not dsn:
        return False
    sql = """
        INSERT INTO offers (
            snapshot_ts, supplier, price_dollars_per_kwh, rate_type, term_months,
            etf, etf_amount, monthly_fee, monthly_fee_amount, renewable, promo, intro_price, url,
            selection_type
        ) VALUES (
            %(snapshot_ts)s, %(supplier)s, %(price_dollars_per_kwh)s, %(rate_type)s, %(term_months)s,
            %(etf)s, %(etf_amount)s, %(monthly_fee)s, %(monthly_fee_amount)s, %(renewable)s, %(promo)s,
            %(intro_price)s, %(url)s, %(selection_type)s
        )
    """
    if commodity == "gas":
        sql = sql.replace("INSERT INTO offers", "INSERT INTO gas_offers").replace(
            "supplier, price_dollars_per_kwh, rate_type", "supplier, price_dollars_per_ccf, rate_type"
        )
    try:
        with psycopg2.connect(dsn) as conn:
            with conn.cursor() as cur:
                for row in rows:
                    payload = row.copy()
                    payload["snapshot_ts"] = snapshot_ts
                    payload["url"] = url
                    cur.execute(sql, payload)
        return True
    except Exception as exc:
        print(f"Warning: could not write {commodity} DB snapshot ({type(exc).__name__}).", file=sys.stderr)
        return False

def _env_or_arg(val, env_key: str):
    return val if val is not None else os.environ.get(env_key)

def send_email_alert(subject: str, body: str, smtp_host: str, smtp_port: int, smtp_user: str | None,
                     smtp_pass: str | None, smtp_from: str, smtp_to: str, starttls: bool = True) -> None:
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = smtp_from
    msg["To"] = smtp_to
    msg.set_content(body)
    with smtplib.SMTP(smtp_host, smtp_port, timeout=20) as server:
        if starttls:
            server.starttls(context=ssl.create_default_context())
        if smtp_user and smtp_pass:
            server.login(smtp_user, smtp_pass)
        server.send_message(msg)

def ensure_alerts_schema(db_path: str) -> None:
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                threshold REAL NOT NULL,
                email_to TEXT NOT NULL,
                term_expr TEXT,
                active INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL,
                commodity TEXT NOT NULL DEFAULT 'electricity' CHECK (commodity IN ('electricity', 'gas'))
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS alert_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                alert_id INTEGER NOT NULL,
                triggered_at TEXT NOT NULL,
                price REAL NOT NULL,
                term_months INTEGER,
                supplier TEXT,
                message TEXT,
                FOREIGN KEY(alert_id) REFERENCES alerts(id)
            )
            """
        )
        cur.execute("PRAGMA table_info(alerts)")
        cols = {row[1] for row in cur.fetchall()}
        if "term_expr" not in cols:
            cur.execute("ALTER TABLE alerts ADD COLUMN term_expr TEXT")
        if "commodity" not in cols:
            cur.execute("ALTER TABLE alerts ADD COLUMN commodity TEXT NOT NULL DEFAULT 'electricity'")
        conn.commit()

def load_alerts(db_path: str, commodity=None) -> list[dict]:
    if not db_path or not os.path.exists(db_path):
        return []
    ensure_alerts_schema(db_path)
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        sql = "SELECT id, name, threshold, email_to, term_expr, active, commodity FROM alerts WHERE active = 1"
        args = ()
        if commodity is not None:
            sql += " AND commodity = ?"
            args = (commodity,)
        cur.execute(sql + " ORDER BY id DESC", args)
        rows = cur.fetchall()
    return [dict(r) for r in rows]

def record_alert_history(db_path: str, alert_id: int, triggered_at: str, price: float,
                         term_months: int | None, supplier: str, message: str) -> None:
    if not db_path:
        return
    ensure_alerts_schema(db_path)
    with closing(sqlite3.connect(db_path)) as conn, conn:
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO alert_history (alert_id, triggered_at, price, term_months, supplier, message)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (alert_id, triggered_at, price, term_months, supplier, message),
        )
        conn.commit()

def parse_term_expression(expr: str) -> tuple[float | None, float | None]:
    expr = (expr or "").strip().lower()
    if not expr:
        return None, None

    cleaned = expr.replace("months", "").replace("month", "").replace("mos", "").replace("mo", "")
    cleaned = cleaned.replace("to", "-")
    cleaned = cleaned.replace(" ", "")

    if cleaned.startswith((">=", "<=", ">", "<")):
        op = cleaned[:2] if cleaned[:2] in {">=", "<="} else cleaned[:1]
        val_str = cleaned[len(op):]
        val = float(val_str)
        if op == ">=":
            return val, None
        if op == ">":
            return val + 1e-9, None
        if op == "<=":
            return None, val
        if op == "<":
            return None, val - 1e-9

    if cleaned.endswith("+"):
        val = float(cleaned[:-1])
        return val, None

    if "-" in cleaned:
        lo, hi = cleaned.split("-", 1)
        return float(lo), float(hi)

    if cleaned.startswith(("=", "==")):
        val = float(cleaned.lstrip("="))
        return val, val

    if "exact" in expr:
        val = float(cleaned.replace("exactly", "").replace("exact", ""))
        return val, val

    val = float(cleaned)
    return val, val

def term_matches(term_months: int | None, term_expr: str | None) -> bool:
    if not term_expr:
        return True
    if term_months is None:
        return False
    min_val, max_val = parse_term_expression(term_expr)
    if min_val is not None and term_months < min_val:
        return False
    if max_val is not None and term_months > max_val:
        return False
    return True

# ---------- Scan, alerts, and command-line entry point ----------

def smtp_sender(args):
    host = _env_or_arg(args.smtp_host, "ALERT_SMTP_HOST")
    sender = _env_or_arg(args.smtp_from, "ALERT_SMTP_FROM")
    if not host or not sender:
        return None
    port = int(_env_or_arg(args.smtp_port, "ALERT_SMTP_PORT") or 587)
    user = _env_or_arg(args.smtp_user, "ALERT_SMTP_USER")
    password = _env_or_arg(args.smtp_pass, "ALERT_SMTP_PASS")

    def send(recipient, subject, body):
        send_email_alert(subject, body, host, port, user, password, sender, recipient,
                         starttls=not args.no_smtp_starttls)

    return send


def check_alerts(args, db_path, commodity, timestamp, best_per_term, send):
    alerts = load_alerts(db_path, commodity) if db_path else []
    recipient = _env_or_arg(args.smtp_to, "ALERT_SMTP_TO")
    if args.alert_below is not None:
        alerts.append({"name": "Command-line threshold", "threshold": args.alert_below,
                       "email_to": recipient, "term_expr": None})
    unit = RATE_UNITS[commodity]
    for alert in alerts:
        threshold = alert["threshold"]
        try:
            matches = [
                row for row in best_per_term
                if row["price_dollars_per_kwh"] < threshold
                and term_matches(row["term_months"], alert["term_expr"])
            ]
        except ValueError:
            print(f"Warning: invalid term qualifier on {commodity} alert {alert.get('id', 'CLI')}.", file=sys.stderr)
            continue
        lines = []
        for row in sorted(matches, key=lambda offer: offer["price_dollars_per_kwh"]):
            rate = row["price_dollars_per_kwh"]
            line = (f"${rate:.4f}/{unit} below ${threshold:.4f}/{unit} "
                    f"for {row['term_months']} months - {row['supplier']}")
            lines.append(line)
            print(f"ALERT: {line}")
            if "id" in alert:
                record_alert_history(db_path, alert["id"], timestamp, rate, row["term_months"], row["supplier"], line)
        if not lines:
            continue
        if not send or not alert["email_to"]:
            print(f"Warning: SMTP or recipient missing for {commodity} alert.", file=sys.stderr)
            continue
        try:
            send(alert["email_to"], f"Apples to Apples {commodity} rate alert: {alert['name']}",
                 "\n".join(lines))
            print(f"{commodity.title()} alert accepted by SMTP.")
        except (OSError, smtplib.SMTPException, ValueError) as exc:
            print(f"Warning: {commodity} alert email failed ({type(exc).__name__}).", file=sys.stderr)


def save_snapshot(args, commodity, best, best_per_term, timestamp, url):
    db_rows = [dict(best, selection_type="overall")]
    db_rows.extend(dict(row, selection_type="term_best") for row in best_per_term)
    written = write_snapshot_to_db(db_rows, timestamp, url, commodity)
    output = {key: value for key, value in best.items()
              if key not in {"details_url", "eligibility", "fee_details"}}
    if commodity == "gas":
        output["price_dollars_per_ccf"] = output.pop("price_dollars_per_kwh")
        csv_path = args.gas_csv if args.commodity == "all" else (args.csv or args.gas_csv)
        output = {key: output[key] for key in (
            "supplier", "price_dollars_per_ccf", "rate_type", "term_months", "etf", "etf_amount",
            "monthly_fee", "monthly_fee_amount", "renewable", "promo", "intro_price",
        )}
    else:
        csv_path = args.csv or "apples_to_apples_snapshot_v2.csv"
    if not args.no_csv:
        row = dict(output, timestamp=timestamp, url=url)
        try:
            with open(csv_path, "a", newline="", encoding="utf-8") as file:
                writer = csv.DictWriter(file, fieldnames=["timestamp", *output, "url"])
                if file.tell() == 0:
                    writer.writeheader()
                writer.writerow(row)
        except OSError as exc:
            print(f"Warning: could not write {commodity} CSV ({type(exc).__name__}).", file=sys.stderr)
            return False
    elif not written:
        print(f"Warning: no {commodity} snapshot destination succeeded.", file=sys.stderr)
        return False
    if args.json:
        print(json.dumps(output, indent=2))
    return True


def scan(args, commodity, db_path, send):
    url = args.url or SOURCE_URLS[commodity]
    now = datetime.now()
    timestamp = now.strftime("%Y-%m-%d %H:%M:%S")
    observed_at = now.isoformat(timespec="microseconds")
    try:
        html = fetch_html(url, verify=not args.insecure)
        standalone = extract_rows(html, commodity=commodity, source_url=url,
                                  exclude_required_bundles=True, with_details=True)
        qualified = [row for row in standalone if qualifies_for_alert(row)]
        term_winners = choose_lowest_per_term(qualified)
        if commodity == "electricity":
            # Preserve the established PostgreSQL and CSV series for existing reports.
            snapshots = extract_rows(html)
            snapshot_best = choose_lowest(snapshots)
            snapshot_terms = choose_lowest_per_term(snapshots)
        else:
            snapshot_best = choose_lowest(qualified)
            snapshot_terms = term_winners
    except (RuntimeError, ValueError) as exc:
        print(f"[{timestamp}] {commodity.title()} scan failed ({type(exc).__name__}).", file=sys.stderr)
        if db_path:
            record_market(db_path, commodity, observed_at, "failed", message="The source could not be read or verified.")
        return False

    if db_path:
        record_market(db_path, commodity, observed_at, "success" if term_winners else "empty",
                      term_winners, None if term_winners else "No qualifying standalone offers.")
    if not snapshot_best:
        print(f"[{timestamp}] No qualifying {commodity} offers found.")
        return True
    unit = RATE_UNITS[commodity]
    for row in sorted(qualified, key=lambda offer: offer["price_dollars_per_kwh"])[:args.top]:
        print(f"[{timestamp}] {commodity.title()} ${row['price_dollars_per_kwh']:.4f}/{unit}, "
              f"{row['term_months']} months - {row['supplier']}")
    saved = save_snapshot(args, commodity, snapshot_best, snapshot_terms, timestamp, url)
    check_alerts(args, db_path, commodity, timestamp, term_winners, send)
    return saved


def main():
    parser = argparse.ArgumentParser(description="Scan fixed standalone rates on Ohio Apples to Apples.")
    parser.add_argument("--commodity", choices=[*RATE_UNITS, "all"], default="electricity")
    parser.add_argument("--url", help="Override the chart URL when scanning a single fuel.")
    parser.add_argument("--csv", help="Electric or single-fuel CSV path.")
    parser.add_argument("--gas-csv", default="apples_to_apples_gas_snapshot.csv")
    parser.add_argument("--no-csv", action="store_true")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--top", type=int, default=5, help="Number of qualifying offers to print.")
    parser.add_argument("--alert-below", type=float, help="One-time alert threshold in the selected fuel's unit.")
    parser.add_argument("--smtp-host")
    parser.add_argument("--smtp-port", type=int)
    parser.add_argument("--smtp-user")
    parser.add_argument("--smtp-pass")
    parser.add_argument("--smtp-from")
    parser.add_argument("--smtp-to")
    parser.add_argument("--alerts-db", help="SQLite path. Env: ALERTS_DB.")
    parser.add_argument("--renewal-reminders", action="store_true", help="Check contract renewal reminders.")
    tls = parser.add_mutually_exclusive_group()
    tls.add_argument("--smtp-starttls", action="store_true", help="Enable STARTTLS (default).")
    tls.add_argument("--no-smtp-starttls", action="store_true")
    parser.add_argument("--insecure", action="store_true", help="Skip chart certificate verification.")
    args = parser.parse_args()
    if args.commodity == "all" and (args.url is not None or args.alert_below is not None):
        parser.error("--url and --alert-below require a single commodity")
    if args.insecure and urllib3:
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    db_path = _env_or_arg(args.alerts_db, "ALERTS_DB")
    send = smtp_sender(args)
    results = []
    for commodity in RATE_UNITS if args.commodity == "all" else (args.commodity,):
        try:
            results.append(scan(args, commodity, db_path, send))
        except (OSError, sqlite3.Error) as exc:
            print(f"{commodity.title()} scan could not save results ({type(exc).__name__}).", file=sys.stderr)
            results.append(False)
    if args.renewal_reminders:
        if db_path and send:
            reminders = send_due_reminders(db_path, datetime.now().date(), send)
            for commodity, status in reminders.items():
                if status in {"sent", "failed"}:
                    print(f"{commodity.title()} renewal reminder: {status}.")
            results.append("failed" not in reminders.values())
        else:
            print("Renewal reminders require an alerts database and SMTP.", file=sys.stderr)
            results.append(False)
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
