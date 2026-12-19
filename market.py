"""Market data shared by the scheduled scanner and the LAN dashboard."""

from contextlib import closing
import sqlite3


CHART = "https://energychoice.ohio.gov/ApplesToApplesComparision.aspx"
SOURCE_URLS = {
    "electricity": f"{CHART}?Category=Electric&TerritoryId=4&RateCode=1",
    "gas": f"{CHART}?Category=NaturalGas&TerritoryId=10&RateCode=1",
}
RATE_UNITS = {"electricity": "kWh", "gas": "Ccf"}

SCHEMA = """
CREATE TABLE IF NOT EXISTS market_runs (
    id INTEGER PRIMARY KEY, commodity TEXT NOT NULL, observed_at TEXT NOT NULL,
    status TEXT NOT NULL, message TEXT, legacy INTEGER NOT NULL DEFAULT 0,
    UNIQUE (commodity, observed_at, legacy)
);
CREATE TABLE IF NOT EXISTS market_rates (
    run_id INTEGER NOT NULL REFERENCES market_runs(id), term_months INTEGER,
    supplier TEXT NOT NULL, price REAL NOT NULL, details_url TEXT, eligibility TEXT
);
CREATE INDEX IF NOT EXISTS market_rates_run_idx ON market_rates(run_id);
CREATE INDEX IF NOT EXISTS market_runs_lookup_idx ON market_runs(commodity, status, observed_at);
"""


def record_market(db_path, commodity, observed_at, status, offers=(), message=None):
    with closing(sqlite3.connect(db_path)) as db, db:
        db.executescript(SCHEMA)
        run = db.execute(
            "INSERT INTO market_runs (commodity, observed_at, status, message) VALUES (?, ?, ?, ?)",
            (commodity, observed_at, status, message),
        )
        db.executemany(
            "INSERT INTO market_rates VALUES (?, ?, ?, ?, ?, ?)",
            ((run.lastrowid, row["term_months"], row["supplier"], row["price_dollars_per_kwh"],
              row.get("details_url"), row.get("eligibility")) for row in offers),
        )


def import_electric_history(db_path, snapshots):
    """Seed the chart from PostgreSQL snapshots, labelled with the old offer rules."""
    with closing(sqlite3.connect(db_path)) as db, db:
        db.executescript(SCHEMA)
        for timestamp, offers in snapshots:
            cursor = db.execute(
                """INSERT OR IGNORE INTO market_runs (commodity, observed_at, status, legacy)
                   VALUES ('electricity', ?, 'success', 1)""",
                (timestamp,),
            )
            if cursor.rowcount:
                db.executemany(
                    "INSERT INTO market_rates VALUES (?, ?, ?, ?, NULL, NULL)",
                    ((cursor.lastrowid, term, supplier, price) for term, supplier, price in offers),
                )


def read_market(db_path, commodity, days=90, term_months=None):
    with closing(sqlite3.connect(db_path)) as db, db:
        db.executescript(SCHEMA)
        db.row_factory = sqlite3.Row
        latest = db.execute(
            """SELECT observed_at, status, message FROM market_runs WHERE commodity = ? AND legacy = 0
               ORDER BY observed_at DESC LIMIT 1""", (commodity,),
        ).fetchone()
        latest_success = db.execute(
            """SELECT id, observed_at FROM market_runs WHERE commodity = ? AND legacy = 0 AND status = 'success'
               ORDER BY observed_at DESC LIMIT 1""", (commodity,),
        ).fetchone()
        offers = db.execute(
            """SELECT supplier, price, term_months, details_url, eligibility FROM market_rates
               WHERE run_id = ? AND term_months IS NOT NULL ORDER BY price, term_months""",
            (latest_success["id"] if latest_success is not None and latest["status"] != "empty" else None,),
        ).fetchall()
        history = db.execute(
            """SELECT r.observed_at, MIN(p.price) AS price, r.legacy
               FROM market_runs r JOIN market_rates p ON p.run_id = r.id
               WHERE r.commodity = ? AND r.status = 'success' AND (? IS NULL OR p.term_months = ?)
                 AND (? = 0 OR r.observed_at >= date('now', ?)) GROUP BY r.id ORDER BY r.observed_at""",
            (commodity, term_months, term_months, int(days), f"-{int(days)} days"),
        ).fetchall()
        terms = db.execute(
            """SELECT DISTINCT p.term_months FROM market_runs r JOIN market_rates p ON p.run_id = r.id
               WHERE r.commodity = ? AND p.term_months IS NOT NULL ORDER BY p.term_months""", (commodity,),
        ).fetchall()
    return {
        "offers": [dict(row) for row in offers],
        "history": [dict(row) for row in history],
        "latest_scan": dict(latest) if latest is not None else None,
        "latest_success_at": latest_success["observed_at"] if latest_success is not None else None,
        "terms": [row[0] for row in terms],
        "source_url": SOURCE_URLS[commodity],
    }
