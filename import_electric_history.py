"""Import the pre-upgrade electric rate snapshots into the dashboard history."""

import argparse
import csv
from datetime import datetime
from itertools import groupby
import sys

import psycopg2

from market import import_electric_history


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, help="Dashboard SQLite path")
    parser.add_argument("--before", required=True, help="Exclusive upper bound for the legacy snapshots")
    parser.add_argument("--stdin", action="store_true", help="Read a sorted PostgreSQL COPY CSV export")
    args = parser.parse_args()
    if args.stdin:
        cutoff = datetime.fromisoformat(args.before)
        rows = (row for row in csv.reader(sys.stdin) if datetime.fromisoformat(row[0]) < cutoff)
        snapshots = (
            (timestamp.replace(" ", "T"), [
                (int(term) if term else None, supplier, float(price)) for _, term, supplier, price in group
            ])
            for timestamp, group in groupby(rows, key=lambda row: row[0])
        )
        import_electric_history(args.db, snapshots)
        return
    with psycopg2.connect("") as pg, pg.cursor(name="legacy_rates") as rows:
        rows.execute(
            """SELECT snapshot_ts, term_months, supplier, price_dollars_per_kwh
               FROM offers WHERE snapshot_ts < %s ORDER BY snapshot_ts, id""",
            (args.before,),
        )
        snapshots = (
            (timestamp.isoformat(), [(term, supplier, float(price)) for _, term, supplier, price in group])
            for timestamp, group in groupby(rows, key=lambda row: row[0])
        )
        import_electric_history(args.db, snapshots)


if __name__ == "__main__":
    main()
