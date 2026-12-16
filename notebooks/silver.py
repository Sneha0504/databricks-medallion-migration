# Databricks notebook source
# MAGIC %md
# MAGIC # Silver layer
# MAGIC
# MAGIC Types, standardizes and deduplicates the 7 tables gold needs, and writes
# MAGIC a combined rejects table. Reads `medallion.bronze.*` and writes
# MAGIC `medallion.silver.*` (Unity Catalog).
# MAGIC
# MAGIC - Target: Databricks **serverless** compute + **Unity Catalog**.
# MAGIC - Imports the SAME `clean_*` / `validate` transforms used by the local
# MAGIC   pipeline and tests (`src/silver.py`), so there is no duplicated logic.
# MAGIC
# MAGIC **Executed on Databricks Free Edition on 2026-12-16** via the asset bundle
# MAGIC (the `silver` task of the `medallion_migration` job); the run succeeded and
# MAGIC `silver.rejects` came out empty (0 rows). The transforms it calls are also
# MAGIC covered by the local pytest suite.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "..")))

from pyspark.sql import SparkSession

from src import config, silver

spark = SparkSession.builder.getOrCreate()

# logical table name -> clean_* transform function (same mapping as run_silver.py)
CLEANERS = {
    "orders": silver.clean_orders,
    "order_items": silver.clean_order_items,
    "order_payments": silver.clean_order_payments,
    "customers": silver.clean_customers,
    "sellers": silver.clean_sellers,
    "products": silver.clean_products,
    "category_translation": silver.clean_category_translation,
}

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.CATALOG}.{config.SILVER_SCHEMA}")

# COMMAND ----------

all_rejects = None

for name, clean_fn in CLEANERS.items():
    bronze_df = spark.table(f"{config.CATALOG}.{config.BRONZE_SCHEMA}.{name}")
    typed = clean_fn(bronze_df)

    spec = silver.SILVER_SPECS[name]
    clean, rejects = silver.validate(
        typed, name, spec["key_cols"], spec["required_cols"]
    )

    table = f"{config.CATALOG}.{config.SILVER_SCHEMA}.{name}"
    (
        clean.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )
    print(f"wrote {table}: {spark.table(table).count():,} rows")

    all_rejects = rejects if all_rejects is None else all_rejects.unionByName(rejects)

# COMMAND ----------

# one combined rejects table
rejects_table = f"{config.CATALOG}.{config.SILVER_SCHEMA}.rejects"
(
    all_rejects.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(rejects_table)
)
print(f"wrote {rejects_table}: {spark.table(rejects_table).count():,} rows")
print("SILVER DONE")
