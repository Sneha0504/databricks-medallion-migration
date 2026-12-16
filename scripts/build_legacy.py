"""Build the legacy star-schema mart in DuckDB.

The "legacy platform" in the project spec is PostgreSQL in Docker. Docker is not
available on this machine (see docs/platform_notes.md), so we use DuckDB, which
the spec allows as a fallback. The star schema itself is the shared contract in
docs/star_schema.md, so the legacy mart and the later Databricks gold layer stay
comparable.

This script:
  1. creates the DuckDB database at data/legacy/legacy.duckdb,
  2. runs the SQL scripts in sql/legacy/ in order (dims first, then the fact),
  3. prints real row counts and the key totals,
  4. runs the internal cross-checks and prints whether they pass.

Run with:  ./.venv/bin/python scripts/build_legacy.py
"""

import glob
import os
import sys

import duckdb

# Make "src" importable when running this file directly.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src import config

SQL_DIR = os.path.join(config.ROOT_DIR, "sql", "legacy")
DB_PATH = os.path.join(config.LEGACY_DIR, "legacy.duckdb")

TABLES = ["dim_date", "dim_customer", "dim_seller", "dim_product", "fact_orders"]


def run_sql_scripts(con):
    """Run every .sql file in sql/legacy/ in filename order."""
    sql_files = sorted(glob.glob(os.path.join(SQL_DIR, "*.sql")))
    for path in sql_files:
        with open(path) as f:
            sql = f.read()
        # the SQL files reference raw CSVs as '${RAW_DIR}/<file>.csv'
        sql = sql.replace("${RAW_DIR}", config.RAW_DIR)
        print(f"Running {os.path.basename(path)} ...")
        con.execute(sql)


def print_row_counts(con):
    print("\n--- Row counts ---")
    for table in TABLES:
        n = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        print(f"{table:14s} {n:>10,}")


def print_key_totals(con):
    print("\n--- Order count by status ---")
    rows = con.execute(
        "SELECT order_status, COUNT(*) AS n "
        "FROM fact_orders GROUP BY order_status ORDER BY n DESC"
    ).fetchall()
    for status, n in rows:
        print(f"{status:14s} {n:>10,}")

    total_price, total_freight, total_payment = con.execute(
        "SELECT SUM(total_price), SUM(total_freight), SUM(total_payment) "
        "FROM fact_orders"
    ).fetchone()
    print("\n--- Key totals (fact_orders) ---")
    print(f"SUM(total_price)   {total_price:>18,.2f}")
    print(f"SUM(total_freight) {total_freight:>18,.2f}")
    print(f"SUM(total_payment) {total_payment:>18,.2f}")


def cross_checks(con):
    """Compare the fact totals against the raw source files."""
    print("\n--- Internal cross-checks (fact vs raw source) ---")

    # fact rows should equal the raw orders row count
    fact_rows = con.execute("SELECT COUNT(*) FROM fact_orders").fetchone()[0]
    raw_orders = con.execute(
        f"SELECT COUNT(*) FROM read_csv_auto('{config.raw_path('orders')}')"
    ).fetchone()[0]

    # price / freight summed straight from the raw items file
    raw_price, raw_freight = con.execute(
        "SELECT SUM(price), SUM(freight_value) "
        f"FROM read_csv_auto('{config.raw_path('order_items')}')"
    ).fetchone()

    # payment summed straight from the raw payments file
    raw_payment = con.execute(
        "SELECT SUM(payment_value) "
        f"FROM read_csv_auto('{config.raw_path('order_payments')}')"
    ).fetchone()[0]

    fact_price, fact_freight, fact_payment = con.execute(
        "SELECT SUM(total_price), SUM(total_freight), SUM(total_payment) "
        "FROM fact_orders"
    ).fetchone()

    checks = [
        ("fact_orders rows == raw orders rows", fact_rows, raw_orders),
        ("SUM(total_price) == raw SUM(price)", fact_price, raw_price),
        ("SUM(total_freight) == raw SUM(freight_value)", fact_freight, raw_freight),
        ("SUM(total_payment) == raw SUM(payment_value)", fact_payment, raw_payment),
    ]

    all_ok = True
    for label, got, expected in checks:
        # round the money sums so tiny float noise doesn't cause a false fail
        ok = round(float(got), 2) == round(float(expected), 2)
        all_ok = all_ok and ok
        mark = "OK " if ok else "FAIL"
        print(f"[{mark}] {label}")
        print(f"        fact={got:,.2f}  raw={expected:,.2f}")

    return all_ok


def main():
    os.makedirs(config.LEGACY_DIR, exist_ok=True)
    # rebuild from scratch each run so the output is reproducible
    if os.path.exists(DB_PATH):
        os.remove(DB_PATH)

    con = duckdb.connect(DB_PATH)
    try:
        run_sql_scripts(con)
        print_row_counts(con)
        print_key_totals(con)
        ok = cross_checks(con)
    finally:
        con.close()

    print(f"\nLegacy mart written to: {DB_PATH}")
    if ok:
        print("ALL CROSS-CHECKS PASSED")
    else:
        print("SOME CROSS-CHECKS FAILED - see above")
        sys.exit(1)


if __name__ == "__main__":
    main()
