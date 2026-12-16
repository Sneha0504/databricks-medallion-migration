# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline run history
# MAGIC
# MAGIC Shows recent pipeline runs and any failures from the run_log table
# MAGIC (`medallion.gold.run_log`), which the scheduled job appends to on every run.
# MAGIC
# MAGIC - Target: Databricks **serverless** compute + **Unity Catalog**.
# MAGIC
# MAGIC **AUTHORED but NOT EXECUTED here** (no Databricks workspace / CLI on the
# MAGIC build machine - see `docs/platform_notes.md`). The local equivalent is
# MAGIC `scripts/show_run_history.py`, which reads the same run_log and HAS been run
# MAGIC (see the project README / report for its real output).

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

RUN_LOG = "medallion.gold.run_log"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recent runs (most recent first)
# MAGIC On Databricks you can swap `.show(...)` for `display(...)` for a nicer table.

# COMMAND ----------

run_log = spark.table(RUN_LOG)

(
    run_log.orderBy(F.col("start_time").desc())
    .select("run_id", "step_name", "status", "start_time", "duration_s", "error_message")
    .show(30, truncate=False)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Failed steps only

# COMMAND ----------

(
    run_log.filter(F.col("status") == "failed")
    .orderBy(F.col("start_time").desc())
    .select("run_id", "step_name", "start_time", "error_message")
    .show(50, truncate=False)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## One row per run: how many steps succeeded / failed

# COMMAND ----------

(
    run_log.groupBy("run_id")
    .agg(
        F.min("start_time").alias("started"),
        F.count("*").alias("steps"),
        F.sum(F.when(F.col("status") == "success", 1).otherwise(0)).alias("succeeded"),
        F.sum(F.when(F.col("status") == "failed", 1).otherwise(0)).alias("failed"),
    )
    .orderBy(F.col("started").desc())
    .show(30, truncate=False)
)
