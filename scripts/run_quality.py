"""Quality runner: run data quality checks on the silver and gold layers and
write every result row to the gold.quality_results Delta table.

Reads the silver and gold Delta tables, runs the reusable checks from
src/quality.py (nulls, uniqueness, referential integrity, value ranges and
accepted values), collects one result row per check, adds a run_timestamp and
overwrites gold.quality_results (data/lakehouse/gold/quality_results) each run.

Nothing here is hard-coded: the pass/fail numbers come from the actual tables.
Some checks MAY legitimately fail (e.g. an orphan key); we report them honestly
rather than forcing a pass.

A --layer argument controls which checks run, so the pipeline can check silver
right after silver and gold right after gold:

    --layer silver   only the silver checks (~18), overwrites quality_results
    --layer gold     only the gold checks (~14), appends to quality_results
    --layer all      both (32), overwrites quality_results (the default)

The pipeline runs `--layer silver` (first, overwrite) then later `--layer gold`
(append), so the two together leave all 32 rows. A standalone `make quality`
runs `--layer all` and writes all 32 at once.

Run with:  ./.venv/bin/python scripts/run_quality.py [--layer silver|gold|all]
(build the tables first with `make legacy bronze silver gold`)
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from src import config, quality
from src.delta_io import read_delta, write_delta
from src.spark_session import get_spark

# the 8 real order statuses in the Olist data
ORDER_STATUSES = {
    "delivered",
    "shipped",
    "canceled",
    "unavailable",
    "invoiced",
    "processing",
    "created",
    "approved",
}

# schema for the quality_results table (before run_timestamp is added)
RESULTS_SCHEMA = StructType([
    StructField("layer", StringType()),
    StructField("table", StringType()),
    StructField("check_name", StringType()),
    StructField("check_type", StringType()),
    StructField("passed", BooleanType()),
    StructField("observed", LongType()),
    StructField("details", StringType()),
])


def silver_checks(spark):
    """Run the silver-layer checks and return a list of result dicts."""
    orders = read_delta(spark, config.SILVER_SCHEMA, "orders")
    order_items = read_delta(spark, config.SILVER_SCHEMA, "order_items")
    order_payments = read_delta(spark, config.SILVER_SCHEMA, "order_payments")
    customers = read_delta(spark, config.SILVER_SCHEMA, "customers")
    sellers = read_delta(spark, config.SILVER_SCHEMA, "sellers")
    products = read_delta(spark, config.SILVER_SCHEMA, "products")

    results = []

    # natural-key uniqueness
    results.append(quality.check_unique(orders, ["order_id"], "silver", "orders"))
    results.append(quality.check_unique(customers, ["customer_id"], "silver", "customers"))
    results.append(quality.check_unique(sellers, ["seller_id"], "silver", "sellers"))
    results.append(quality.check_unique(products, ["product_id"], "silver", "products"))
    results.append(
        quality.check_unique(order_items, ["order_id", "order_item_id"], "silver", "order_items")
    )
    results.append(
        quality.check_unique(
            order_payments, ["order_id", "payment_sequential"], "silver", "order_payments"
        )
    )

    # not-null on the natural keys
    results.append(quality.check_not_null(orders, "order_id", "silver", "orders"))
    results.append(quality.check_not_null(customers, "customer_id", "silver", "customers"))
    results.append(quality.check_not_null(sellers, "seller_id", "silver", "sellers"))
    results.append(quality.check_not_null(products, "product_id", "silver", "products"))
    results.append(quality.check_not_null(order_items, "order_id", "silver", "order_items"))
    results.append(quality.check_not_null(order_items, "order_item_id", "silver", "order_items"))
    results.append(quality.check_not_null(order_payments, "order_id", "silver", "order_payments"))
    results.append(
        quality.check_not_null(
            order_payments, "payment_sequential", "silver", "order_payments"
        )
    )

    # value ranges (money is never negative)
    results.append(quality.check_value_range(order_items, "price", 0, None, "silver", "order_items"))
    results.append(
        quality.check_value_range(order_items, "freight_value", 0, None, "silver", "order_items")
    )
    results.append(
        quality.check_value_range(
            order_payments, "payment_value", 0, None, "silver", "order_payments"
        )
    )

    # accepted values for order_status
    results.append(
        quality.check_accepted_values(orders, "order_status", ORDER_STATUSES, "silver", "orders")
    )

    return results


def gold_checks(spark):
    """Run the gold-layer checks and return a list of result dicts."""
    fact = read_delta(spark, config.GOLD_SCHEMA, "fact_orders")
    dim_customer = read_delta(spark, config.GOLD_SCHEMA, "dim_customer")
    dim_date = read_delta(spark, config.GOLD_SCHEMA, "dim_date")
    dim_seller = read_delta(spark, config.GOLD_SCHEMA, "dim_seller")
    dim_product = read_delta(spark, config.GOLD_SCHEMA, "dim_product")

    results = []

    # fact primary key: unique + not null
    results.append(quality.check_unique(fact, ["order_id"], "gold", "fact_orders"))
    results.append(quality.check_not_null(fact, "order_id", "gold", "fact_orders"))

    # referential integrity from the fact to the dims
    results.append(
        quality.check_referential_integrity(
            fact, "customer_id", dim_customer, "customer_id", "gold", "fact_orders"
        )
    )
    results.append(
        quality.check_referential_integrity(
            fact, "order_purchase_date_key", dim_date, "date_key", "gold", "fact_orders"
        )
    )
    # these two ignore null FKs (orders with no items)
    results.append(
        quality.check_referential_integrity(
            fact, "primary_seller_id", dim_seller, "seller_id", "gold", "fact_orders"
        )
    )
    results.append(
        quality.check_referential_integrity(
            fact, "primary_product_id", dim_product, "product_id", "gold", "fact_orders"
        )
    )

    # measures are never negative
    for col in ["total_price", "total_freight", "total_payment", "item_count"]:
        results.append(quality.check_value_range(fact, col, 0, None, "gold", "fact_orders"))

    # dimension primary keys are unique
    results.append(quality.check_unique(dim_customer, ["customer_id"], "gold", "dim_customer"))
    results.append(quality.check_unique(dim_seller, ["seller_id"], "gold", "dim_seller"))
    results.append(quality.check_unique(dim_product, ["product_id"], "gold", "dim_product"))
    results.append(quality.check_unique(dim_date, ["date_key"], "gold", "dim_date"))

    return results


def main():
    parser = argparse.ArgumentParser(description="Run data quality checks.")
    parser.add_argument(
        "--layer",
        choices=["silver", "gold", "all"],
        default="all",
        help="Which layer's checks to run (default: all).",
    )
    args = parser.parse_args()

    spark = get_spark("run_quality")

    # Pick the checks for the requested layer(s).
    results = []
    if args.layer in ("silver", "all"):
        results += silver_checks(spark)
    if args.layer in ("gold", "all"):
        results += gold_checks(spark)

    # Write to gold.quality_results. The gold-only run APPENDS (it runs after the
    # silver-only run in the pipeline, which already overwrote the table), so the
    # two together leave all 32 rows. silver-only and all overwrite cleanly.
    mode = "append" if args.layer == "gold" else "overwrite"
    df = spark.createDataFrame(results, RESULTS_SCHEMA)
    df = df.withColumn("run_timestamp", F.current_timestamp())
    write_delta(spark, df, config.GOLD_SCHEMA, "quality_results", mode=mode)

    # summary
    total = len(results)
    failed = [r for r in results if not r["passed"]]
    passed = total - len(failed)

    print(f"\n--- Quality checks: layer={args.layer} ({total} total, mode={mode}) ---")
    for r in results:
        mark = "OK  " if r["passed"] else "FAIL"
        print(
            f"[{mark}] {r['layer']:6s} {r['table']:16s} {r['check_name']:34s} "
            f"observed={r['observed']}"
        )

    print(f"\nPASSED: {passed}/{total}    FAILED: {len(failed)}/{total}")
    if failed:
        print("\nFailing checks:")
        for r in failed:
            print(f"  - {r['layer']}.{r['table']}: {r['check_name']} "
                  f"(observed={r['observed']}, {r['details']})")
    else:
        print("All quality checks passed.")

    print("\nResults written to gold.quality_results "
          f"({config.delta_path(config.GOLD_SCHEMA, 'quality_results')})")

    spark.stop()


if __name__ == "__main__":
    main()
