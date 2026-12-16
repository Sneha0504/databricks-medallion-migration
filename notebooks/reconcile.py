# Databricks notebook source
# MAGIC %md
# MAGIC # Reconcile (gold vs legacy baseline)
# MAGIC
# MAGIC Computes the gold-side reconciliation numbers (row counts per table, order
# MAGIC counts by status, money totals) from `medallion.gold.*` and compares them
# MAGIC to the legacy baseline.
# MAGIC
# MAGIC - Target: Databricks **serverless** compute + **Unity Catalog**.
# MAGIC - The legacy platform (PostgreSQL / DuckDB) does **not** run on Databricks,
# MAGIC   so the legacy baseline numbers are expected as a small Unity Catalog table
# MAGIC   `medallion.gold.legacy_baseline` (metric, value), exported from the
# MAGIC   legacy mart and uploaded. If that table is absent the notebook just prints
# MAGIC   the gold numbers. The full legacy-vs-gold comparison with the written
# MAGIC   report is `scripts/reconcile.py`, which runs locally against the DuckDB
# MAGIC   mart and produces `docs/reconciliation_report.md`.
# MAGIC
# MAGIC **Executed on Databricks Free Edition on 2026-12-16** via the asset bundle
# MAGIC (the `reconcile` task of the `medallion_migration` job). The
# MAGIC `medallion.gold.legacy_baseline` table (16 rows, exported from the local
# MAGIC legacy DuckDB mart) was uploaded beforehand, so the full gold-vs-legacy
# MAGIC comparison ran and passed: row counts, money totals, and status counts all
# MAGIC matched.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "..")))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src import config

spark = SparkSession.builder.getOrCreate()

TABLES = ["fact_orders", "dim_customer", "dim_seller", "dim_product", "dim_date"]


def t(schema, table):
    return spark.table(f"{config.CATALOG}.{schema}.{table}")


# COMMAND ----------

# --- gold-side numbers ---
counts = {name: t(config.GOLD_SCHEMA, name).count() for name in TABLES}

fact = t(config.GOLD_SCHEMA, "fact_orders")
totals_row = fact.select(
    F.round(F.sum("total_price"), 2).alias("total_price"),
    F.round(F.sum("total_freight"), 2).alias("total_freight"),
    F.round(F.sum("total_payment"), 2).alias("total_payment"),
).collect()[0]

status_counts = {
    r["order_status"]: r["count"]
    for r in fact.groupBy("order_status").count().collect()
}

print("--- Gold row counts ---")
for name in TABLES:
    print(f"{name:14s} {counts[name]:>10,}")

print("\n--- Gold money totals (2dp) ---")
for key in ["total_price", "total_freight", "total_payment"]:
    print(f"{key:14s} {totals_row[key]:>16,.2f}")

print("\n--- Gold order counts by status ---")
for status, n in sorted(status_counts.items(), key=lambda kv: -kv[1]):
    print(f"{status:14s} {n:>10,}")

# COMMAND ----------

# --- compare to the legacy baseline table if it has been uploaded ---
baseline_table = f"{config.CATALOG}.{config.GOLD_SCHEMA}.legacy_baseline"
if spark.catalog.tableExists(baseline_table):
    baseline = {
        r["metric"]: r["value"] for r in spark.table(baseline_table).collect()
    }
    print("Comparing gold to legacy_baseline:")
    overall_pass = True

    # row counts
    for name in TABLES:
        legacy_val = baseline.get(f"count_{name}")
        ok = legacy_val is not None and int(legacy_val) == counts[name]
        overall_pass = overall_pass and ok
        print(f"[{'OK ' if ok else 'FAIL'}] count_{name}: gold={counts[name]} legacy={legacy_val}")

    # money totals (compare gold rounded-to-2dp as a string against the baseline string)
    for key in ["total_price", "total_freight", "total_payment"]:
        legacy_val = baseline.get(key)
        gold_val = f"{totals_row[key]:.2f}"
        ok = legacy_val is not None and legacy_val == gold_val
        overall_pass = overall_pass and ok
        print(f"[{'OK ' if ok else 'FAIL'}] {key}: gold={gold_val} legacy={legacy_val}")

    # order counts by status
    status_metrics = sorted(m for m in baseline if m.startswith("status_"))
    for metric in status_metrics:
        status = metric[len("status_"):]
        legacy_val = baseline.get(metric)
        gold_n = status_counts.get(status, 0)
        ok = legacy_val is not None and int(legacy_val) == gold_n
        overall_pass = overall_pass and ok
        print(f"[{'OK ' if ok else 'FAIL'}] {metric}: gold={gold_n} legacy={legacy_val}")

    print("RECONCILE PASS" if overall_pass else "RECONCILE FAIL")

    # Fail the task if gold does not match the baseline, so the job stops here.
    if not overall_pass:
        raise Exception("reconciliation mismatch vs legacy_baseline")
else:
    print(
        f"{baseline_table} not found - upload the legacy baseline to run the "
        "full comparison. Locally, scripts/reconcile.py does this against DuckDB."
    )

print("RECONCILE DONE")
