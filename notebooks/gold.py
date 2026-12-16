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
# MAGIC **AUTHORED but NOT EXECUTED here** (no Databricks workspace / CLI on the
# MAGIC build machine - see `docs/platform_notes.md`). The transforms it calls are
# MAGIC covered by the local pytest suite.
# MAGIC
# MAGIC **Unity Catalog governance:** after this notebook creates the gold tables,
# MAGIC apply the grants, comments, and classification tags authored in
# MAGIC `sql/databricks/grants_comments_tags.sql` (GRANTs on the catalog/schemas,
# MAGIC `COMMENT ON TABLE`/`COMMENT ON COLUMN`, and PII `SET TAGS`). That file is
# MAGIC authored for Unity Catalog and NOT executed in this build (no workspace).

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
