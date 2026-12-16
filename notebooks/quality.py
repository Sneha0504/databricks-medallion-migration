# Databricks notebook source
# MAGIC %md
# MAGIC # Quality checks
# MAGIC
# MAGIC Runs the data quality checks on the silver and gold layers and writes one
# MAGIC result row per check to `medallion.gold.quality_results` (Unity Catalog).
# MAGIC
# MAGIC - Target: Databricks **serverless** compute + **Unity Catalog**.
# MAGIC - Imports the SAME check functions used by the local pipeline and tests
# MAGIC   (`src/quality.py`), so there is no duplicated logic.
# MAGIC
# MAGIC **Executed on Databricks Free Edition on 2026-12-16** via the asset bundle
# MAGIC (the `quality_silver` and `quality_gold` tasks of the `medallion_migration`
# MAGIC job); both runs succeeded — 8/8 silver checks and 8/8 gold checks passed (16
# MAGIC total). (The local pipeline's `scripts/run_quality.py` runs a larger set of
# MAGIC 32 checks, 32/32 passing; this notebook is the 16-check subset wired into the
# MAGIC job.) The checks it calls are also covered by the local pytest suite.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "..")))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from src import config, quality

spark = SparkSession.builder.getOrCreate()

# Which layer to check: the job passes layer=silver (first, overwrite) then
# layer=gold (second, append), so the two together leave all 16 rows (8 silver +
# 8 gold). Run on its own the notebook defaults to "all" and writes all 16 at once.
dbutils.widgets.text("layer", "all")  # noqa: F821  (dbutils exists in Databricks)
LAYER = dbutils.widgets.get("layer")  # noqa: F821

ORDER_STATUSES = {
    "delivered", "shipped", "canceled", "unavailable",
    "invoiced", "processing", "created", "approved",
}

RESULTS_SCHEMA = StructType([
    StructField("layer", StringType()),
    StructField("table", StringType()),
    StructField("check_name", StringType()),
    StructField("check_type", StringType()),
    StructField("passed", BooleanType()),
    StructField("observed", LongType()),
    StructField("details", StringType()),
])


def t(schema, table):
    return spark.table(f"{config.CATALOG}.{schema}.{table}")


# COMMAND ----------

results = []

# --- silver checks (run when layer is silver or all) ---
if LAYER in ("silver", "all"):
    orders = t(config.SILVER_SCHEMA, "orders")
    order_items = t(config.SILVER_SCHEMA, "order_items")
    order_payments = t(config.SILVER_SCHEMA, "order_payments")
    customers = t(config.SILVER_SCHEMA, "customers")
    sellers = t(config.SILVER_SCHEMA, "sellers")
    products = t(config.SILVER_SCHEMA, "products")

    results.append(quality.check_unique(orders, ["order_id"], "silver", "orders"))
    results.append(quality.check_unique(customers, ["customer_id"], "silver", "customers"))
    results.append(quality.check_unique(sellers, ["seller_id"], "silver", "sellers"))
    results.append(quality.check_unique(products, ["product_id"], "silver", "products"))
    results.append(quality.check_not_null(orders, "order_id", "silver", "orders"))
    results.append(
        quality.check_value_range(order_items, "price", 0, None, "silver", "order_items")
    )
    results.append(
        quality.check_value_range(
            order_payments, "payment_value", 0, None, "silver", "order_payments"
        )
    )
    results.append(
        quality.check_accepted_values(orders, "order_status", ORDER_STATUSES, "silver", "orders")
    )

# COMMAND ----------

# --- gold checks (run when layer is gold or all) ---
if LAYER in ("gold", "all"):
    fact = t(config.GOLD_SCHEMA, "fact_orders")
    dim_customer = t(config.GOLD_SCHEMA, "dim_customer")
    dim_date = t(config.GOLD_SCHEMA, "dim_date")

    results.append(quality.check_unique(fact, ["order_id"], "gold", "fact_orders"))
    results.append(quality.check_not_null(fact, "order_id", "gold", "fact_orders"))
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
    for col in ["total_price", "total_freight", "total_payment", "item_count"]:
        results.append(quality.check_value_range(fact, col, 0, None, "gold", "fact_orders"))

# COMMAND ----------

# gold runs after silver in the job, so it APPENDS; silver-only and all overwrite.
write_mode = "append" if LAYER == "gold" else "overwrite"
df = spark.createDataFrame(results, RESULTS_SCHEMA)
df = df.withColumn("run_timestamp", F.current_timestamp())
results_table = f"{config.CATALOG}.{config.GOLD_SCHEMA}.quality_results"
writer = df.write.format("delta").mode(write_mode)
if write_mode == "overwrite":
    writer = writer.option("overwriteSchema", "true")
writer.saveAsTable(results_table)

failed = [r for r in results if not r["passed"]]
print(f"quality checks (layer={LAYER}, mode={write_mode}): "
      f"{len(results) - len(failed)}/{len(results)} passed")
print(f"results written to {results_table}")
print("QUALITY DONE")
