# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze layer
# MAGIC
# MAGIC Reads the raw Olist CSVs and writes them as Delta tables in
# MAGIC `medallion.bronze.*` (Unity Catalog).
# MAGIC
# MAGIC - Target: Databricks **serverless** compute + **Unity Catalog**.
# MAGIC - Raw CSVs are read from a **UC volume** (not DBFS), per
# MAGIC   `docs/platform_notes.md`.
# MAGIC - This imports the SAME `read_raw_csv` transform used by the local
# MAGIC   pipeline and tests (`src/bronze.py`), so there is no duplicated logic.
# MAGIC
# MAGIC **AUTHORED but NOT EXECUTED here.** The Databricks CLI is not installed on
# MAGIC the build machine and no Free Edition workspace is configured
# MAGIC (see `docs/platform_notes.md`), so this notebook has not been run on
# MAGIC Databricks. The transform it calls is covered by the local pytest suite.

# COMMAND ----------

import os
import sys

# When deployed via the asset bundle, src/ is uploaded next to notebooks/.
sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "..")))

from pyspark.sql import SparkSession

from src import config
from src.bronze import read_raw_csv

# On Databricks `spark` already exists; getOrCreate() just returns that session
# and keeps the notebook runnable/lint-clean outside Databricks too.
spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

# Raw CSVs are uploaded into a Unity Catalog volume (not DBFS root).
RAW_VOLUME = "/Volumes/medallion/raw/olist"

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {config.CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.CATALOG}.{config.BRONZE_SCHEMA}")

# COMMAND ----------

for name, filename in config.RAW_FILES.items():
    path = f"{RAW_VOLUME}/{filename}"
    df = read_raw_csv(spark, name, path)
    table = f"{config.CATALOG}.{config.BRONZE_SCHEMA}.{name}"
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )
    print(f"wrote {table}: {spark.table(table).count():,} rows")

print("BRONZE DONE")
