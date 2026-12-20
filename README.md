# Apples to Apples rate scanner

Track Duke Energy Ohio residential electricity and natural gas offers. Electricity uses dollars per kilowatt-hour (kWh). Natural gas uses dollars per hundred cubic feet (Ccf).

The dashboard shows the lowest eligible standalone offer for each contract length, scan status, and a rate-history chart. Alerts are per fuel and support term filters such as `12+` and `9-18`. Enter your current supply rate and annual usage for savings estimates, and set an expiration date and recipient for a renewal reminder. The default reminder lead time is 60 days.

The scanner reads the chart and its offer details. The dashboard and alerts omit required bundles, introductory rates, variable plans, and plans with fees or unclear fee details. Confirm the provider's contract summary before enrolling.

## Setup

Requires Python 3.11 or newer. SQLite stores alerts, contracts, and dashboard data. PostgreSQL is optional for rate exports.

```sh
python3 -m venv venv
venv/bin/pip install -r requirements.txt
cp .env.example .env
```

Set `ALERTS_DB` to a persistent SQLite file. Configure `ALERT_SMTP_*` in the environment or the working directory's `.env`. Gmail uses STARTTLS on port 587. Protect the file containing its app password.

For PostgreSQL, apply `schema.sql` as a role authorized to create tables. Set `APPLES_DB_DSN` or the `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, and `PGPASSWORD` environment variables. The scanner needs INSERT on both tables and USAGE on their ID sequences. The original `offers` table and electric CSV columns remain compatible with existing reports. `gas_offers` and the gas CSV use `price_dollars_per_ccf`.

## Schedule scans

```sh
venv/bin/python apples_v2.py --commodity all --renewal-reminders
```

Use `--commodity electricity` or `--commodity gas` for one fuel. The default is electricity. Use `--csv` and `--gas-csv` to override export paths, or `--no-csv` to export only to PostgreSQL. With `ALERTS_DB` set, both modes still record dashboard history. A failed source is recorded without stopping the other fuel.

Existing SQLite rules migrate to electric alerts and retain their history. To import pre-upgrade PostgreSQL electric snapshots, use a read-capable database connection and the actual cutoff at which standalone chart observations began.

```sh
venv/bin/python import_electric_history.py --db alerts.db --before "2026-12-19T14:00:00"
```

The chart labels the legacy electric series because old snapshots could include bundled offers. Gas history builds from actual observations.

## Dashboard

For local development, run `venv/bin/python app.py` and visit `http://127.0.0.1:5000`. For LAN deployment, run `dashboard_wsgi:app` with Gunicorn and TLS. Set `DASHBOARD_HOST` to the exact browser host and port, `DASHBOARD_LAN` to the client subnet, and `FLASK_SECRET_KEY` to a stable secret. Set `DASHBOARD_PASSWORD_HASH` to the Werkzeug password hash for the admin account, or set `DASHBOARD_REQUIRE_LOGIN=0` to let devices on the configured subnet use the dashboard without a login. Keep credentials and TLS keys outside Git.

## Tests

```sh
venv/bin/pip install pytest
venv/bin/python -m pytest -q
```
