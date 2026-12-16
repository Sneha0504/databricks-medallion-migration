# Databricks notebook source
# MAGIC %md
# MAGIC # Gold layer
# MAGIC
# MAGIC Builds the 5 star-schema tables from silver and writes them to
# MAGIC `medallion.gold.*` (Unity Catalog).
# MAGIC
# MAGIC - Target: Databricks **serverless** compute + **Unity Catalog**.
# MAGIC - Imports the SAME `build_*` transforms used by the local pipeline and
# MAGIC   tests (`src/gold.py`), so there is no duplicated logic.
# MAGIC
# MAGIC **Executed on Databricks Free Edition on 2026-12-16** via the asset bundle
# MAGIC (the `gold` task of the `medallion_migration` job); the run succeeded and the
# MAGIC gold tables matched the legacy baseline exactly. The transforms it calls are
# MAGIC also covered by the local pytest suite.
# MAGIC
# MAGIC **Unity Catalog governance:** after this notebook created the gold tables,
# MAGIC part of `sql/databricks/grants_comments_tags.sql` was applied on the same
# MAGIC workspace. What ran: the `account users` catalog grant; all 5 COMMENTs (3
# MAGIC table + 2 column); and exactly 3 classification TAGS —
# MAGIC `dim_customer.customer_unique_id=pii`, `dim_customer.customer_city=pii`, and
# MAGIC the `fact_orders` table-level tags (`data_domain=sales`, `layer=gold`). What
# MAGIC did NOT run: the group-scoped grants (`data-readers` / `data-engineers`),
# MAGIC because those groups don't exist on a single-user Free Edition workspace; and
# MAGIC the other 3 tag statements (`dim_customer.customer_zip_code_prefix`,
# MAGIC `dim_seller.seller_city`, `dim_seller.seller_zip_code_prefix`), kept as further
# MAGIC examples — see the header of that SQL file.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "..")))

from pyspark.sql import SparkSession

from src import config, gold

spark = SparkSession.builder.getOrCreate()


def t(schema, table):
    return spark.table(f"{config.CATALOG}.{schema}.{table}")


# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.CATALOG}.{config.GOLD_SCHEMA}")

# COMMAND ----------

# read silver inputs
orders = t(config.SILVER_SCHEMA, "orders")
order_items = t(config.SILVER_SCHEMA, "order_items")
order_payments = t(config.SILVER_SCHEMA, "order_payments")
customers = t(config.SILVER_SCHEMA, "customers")
sellers = t(config.SILVER_SCHEMA, "sellers")
products = t(config.SILVER_SCHEMA, "products")
category_translation = t(config.SILVER_SCHEMA, "category_translation")

# build gold (same transforms as the local pipeline)
tables = {
    "dim_date": gold.build_dim_date(orders),
    "dim_customer": gold.build_dim_customer(customers),
    "dim_seller": gold.build_dim_seller(sellers),
    "dim_product": gold.build_dim_product(products, category_translation),
    "fact_orders": gold.build_fact_orders(orders, order_items, order_payments),
}

# COMMAND ----------

for name, df in tables.items():
    table = f"{config.CATALOG}.{config.GOLD_SCHEMA}.{name}"
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )
    print(f"wrote {table}: {spark.table(table).count():,} rows")

print("GOLD DONE")
