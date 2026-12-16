"""Silver runner: type/standardize/deduplicate the 7 tables gold needs and
write a single combined rejects table.

Reads the bronze Delta tables, applies the clean_* transforms and validate()
from src/silver.py, writes the clean rows to silver.<table> and all rejected
rows to silver.rejects.

geolocation and order_reviews are intentionally left bronze-only because gold
does not use them.

Run with:  ./.venv/bin/python scripts/run_silver.py
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src import config, silver
from src.delta_io import read_delta, write_delta
from src.spark_session import get_spark

# logical table name -> clean_* transform function
CLEANERS = {
    "orders": silver.clean_orders,
    "order_items": silver.clean_order_items,
    "order_payments": silver.clean_order_payments,
    "customers": silver.clean_customers,
    "sellers": silver.clean_sellers,
    "products": silver.clean_products,
    "category_translation": silver.clean_category_translation,
}


def main():
    spark = get_spark("run_silver")

    all_rejects = None

    print("--- Silver clean row counts ---")
    for name, clean_fn in CLEANERS.items():
        bronze_df = read_delta(spark, config.BRONZE_SCHEMA, name)
        typed = clean_fn(bronze_df)

        spec = silver.SILVER_SPECS[name]
        clean, rejects = silver.validate(
            typed, name, spec["key_cols"], spec["required_cols"]
        )

        write_delta(spark, clean, config.SILVER_SCHEMA, name)
        n = read_delta(spark, config.SILVER_SCHEMA, name).count()
        print(f"silver.{name:22s} {n:>10,}")

        all_rejects = rejects if all_rejects is None else all_rejects.unionByName(rejects)

    # one combined rejects table
    write_delta(spark, all_rejects, config.SILVER_SCHEMA, "rejects")
    rej = read_delta(spark, config.SILVER_SCHEMA, "rejects")
    total_rej = rej.count()

    print("\n--- Rejects by table and reason ---")
    if total_rej == 0:
        print("(none - the raw data has no null/duplicate keys)")
    else:
        rows = (
            rej.groupBy("source_table", "reject_reason")
            .count()
            .orderBy("source_table", "reject_reason")
            .collect()
        )
        for r in rows:
            print(f"{r['source_table']:22s} {r['reject_reason']:35s} {r['count']:>8,}")
    print(f"\nsilver.rejects total rows: {total_rej:,}")

    spark.stop()
    print("SILVER DONE")


if __name__ == "__main__":
    main()
