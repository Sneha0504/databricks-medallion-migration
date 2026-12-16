"""Gold runner: build the 5 star-schema tables from silver and self-verify
them against the legacy mart.

Reads the silver Delta tables, builds the dims + fact with src/gold.py, writes
them to gold.<table>, then prints the real row counts and key totals next to the
legacy values. The legacy values are NOT hard-coded: they are read at run time
from the DuckDB legacy mart (data/legacy/legacy.duckdb, opened read-only), so
the comparison is always against whatever `make legacy` actually produced.

Run with:  ./.venv/bin/python scripts/run_gold.py
(build the legacy mart first with `make legacy`)
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import duckdb

from pyspark.sql import functions as F

from src import config, gold
from src.delta_io import read_delta, write_delta
from src.spark_session import get_spark

LEGACY_DB = os.path.join(config.LEGACY_DIR, "legacy.duckdb")


def load_legacy_targets():
    """Read the legacy target numbers live from the DuckDB mart (read-only).

    Returns (counts, totals, status) dicts, or None if the mart is missing.
    """
    if not os.path.exists(LEGACY_DB):
        return None

    # read_only so we never touch the legacy mart
    con = duckdb.connect(LEGACY_DB, read_only=True)
    try:
        counts = {}
        for name in ["fact_orders", "dim_customer", "dim_seller", "dim_product", "dim_date"]:
            counts[name] = con.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]

        row = con.execute(
            "SELECT SUM(total_price), SUM(total_freight), SUM(total_payment) "
            "FROM fact_orders"
        ).fetchone()
        totals = {
            "total_price": round(float(row[0]), 2),
            "total_freight": round(float(row[1]), 2),
            "total_payment": round(float(row[2]), 2),
        }

        status = {
            s: n
            for s, n in con.execute(
                "SELECT order_status, COUNT(*) FROM fact_orders GROUP BY order_status"
            ).fetchall()
        }
    finally:
        con.close()

    return counts, totals, status


def main():
    targets = load_legacy_targets()
    if targets is None:
        print(f"Legacy mart not found at: {LEGACY_DB}")
        print("Run `make legacy` first to build the legacy star schema, then re-run gold.")
        sys.exit(1)
    target_counts, target_totals, target_status = targets

    spark = get_spark("run_gold")

    # read silver inputs
    orders = read_delta(spark, config.SILVER_SCHEMA, "orders")
    order_items = read_delta(spark, config.SILVER_SCHEMA, "order_items")
    order_payments = read_delta(spark, config.SILVER_SCHEMA, "order_payments")
    customers = read_delta(spark, config.SILVER_SCHEMA, "customers")
    sellers = read_delta(spark, config.SILVER_SCHEMA, "sellers")
    products = read_delta(spark, config.SILVER_SCHEMA, "products")
    category_translation = read_delta(spark, config.SILVER_SCHEMA, "category_translation")

    # build gold
    dim_date = gold.build_dim_date(orders)
    dim_customer = gold.build_dim_customer(customers)
    dim_seller = gold.build_dim_seller(sellers)
    dim_product = gold.build_dim_product(products, category_translation)
    fact_orders = gold.build_fact_orders(orders, order_items, order_payments)

    tables = {
        "dim_date": dim_date,
        "dim_customer": dim_customer,
        "dim_seller": dim_seller,
        "dim_product": dim_product,
        "fact_orders": fact_orders,
    }
    for name, df in tables.items():
        write_delta(spark, df, config.GOLD_SCHEMA, name)

    # re-read fact for verification
    fact = read_delta(spark, config.GOLD_SCHEMA, "fact_orders")

    print("\n--- Row counts (gold vs legacy) ---")
    all_ok = True
    for name in ["fact_orders", "dim_customer", "dim_seller", "dim_product", "dim_date"]:
        n = read_delta(spark, config.GOLD_SCHEMA, name).count()
        target = target_counts[name]
        ok = n == target
        all_ok = all_ok and ok
        mark = "OK " if ok else "FAIL"
        print(f"[{mark}] {name:14s} gold={n:>8,}  legacy={target:>8,}")

    print("\n--- Key totals (gold vs legacy) ---")
    totals = fact.select(
        F.sum("total_price").alias("total_price"),
        F.sum("total_freight").alias("total_freight"),
        F.sum("total_payment").alias("total_payment"),
    ).collect()[0]
    for key in ["total_price", "total_freight", "total_payment"]:
        got = round(float(totals[key]), 2)
        target = target_totals[key]
        ok = got == target
        all_ok = all_ok and ok
        mark = "OK " if ok else "FAIL"
        print(f"[{mark}] SUM({key:13s}) gold={got:>16,.2f}  legacy={target:>16,.2f}")

    print("\n--- Order status counts (gold vs legacy) ---")
    status_rows = {
        r["order_status"]: r["count"]
        for r in fact.groupBy("order_status").count().collect()
    }
    for status, target in sorted(target_status.items(), key=lambda kv: -kv[1]):
        got = status_rows.get(status, 0)
        ok = got == target
        all_ok = all_ok and ok
        mark = "OK " if ok else "FAIL"
        print(f"[{mark}] {status:14s} gold={got:>8,}  legacy={target:>8,}")

    spark.stop()

    if all_ok:
        print("\nALL GOLD CHECKS MATCH LEGACY")
    else:
        print("\nSOME GOLD CHECKS DID NOT MATCH - see above")
        sys.exit(1)


if __name__ == "__main__":
    main()
