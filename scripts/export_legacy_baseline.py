"""Export the legacy baseline numbers from the DuckDB mart to a small CSV.

This CSV (data/legacy/legacy_baseline.csv) is what gets uploaded to Databricks
as the Unity Catalog table `medallion.gold.legacy_baseline`, so the
`notebooks/reconcile.py` notebook can compare the migrated gold layer against
the real legacy numbers without the legacy platform being present on Databricks.

It reads the same legacy mart as scripts/reconcile.py (read-only) and writes:
  - row counts for the 5 gold tables  (count_<table>)
  - the three money totals, rounded to 2dp  (total_price / total_freight / total_payment)
  - order counts by status  (status_<statusname>)

Every number is read live from DuckDB - nothing is hard-coded.

Run with:  ./.venv/bin/python scripts/export_legacy_baseline.py
"""

import csv
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import duckdb

from src import config

LEGACY_DB = os.path.join(config.LEGACY_DIR, "legacy.duckdb")
BASELINE_PATH = os.path.join(config.LEGACY_DIR, "legacy_baseline.csv")

TABLES = ["fact_orders", "dim_customer", "dim_seller", "dim_product", "dim_date"]


def get_baseline(con):
    """Read the baseline numbers from the legacy DuckDB mart as (metric, value)
    rows. Values are strings: counts as integers, money as 2dp."""
    rows = []

    # row counts per table
    for t in TABLES:
        n = con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        rows.append((f"count_{t}", str(n)))

    # money totals (rounded to 2dp, same as reconcile.py compares on)
    totals = con.execute(
        "SELECT SUM(total_price), SUM(total_freight), SUM(total_payment) FROM fact_orders"
    ).fetchone()
    for key, raw in zip(["total_price", "total_freight", "total_payment"], totals):
        rows.append((key, f"{round(float(raw), 2):.2f}"))

    # order counts by status
    status_rows = con.execute(
        "SELECT order_status, COUNT(*) FROM fact_orders GROUP BY order_status"
    ).fetchall()
    for status, n in sorted(status_rows, key=lambda r: -r[1]):
        rows.append((f"status_{status}", str(n)))

    return rows


def main():
    if not os.path.exists(LEGACY_DB):
        print(f"Legacy mart not found at: {LEGACY_DB}")
        print("Run `make legacy` first, then re-run export_legacy_baseline.")
        sys.exit(1)

    con = duckdb.connect(LEGACY_DB, read_only=True)
    try:
        rows = get_baseline(con)
    finally:
        con.close()

    with open(BASELINE_PATH, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["metric", "value"])
        writer.writerows(rows)

    print(f"--- Wrote {len(rows)} rows to {BASELINE_PATH} ---")
    print("metric,value")
    for metric, value in rows:
        print(f"{metric},{value}")


if __name__ == "__main__":
    main()
