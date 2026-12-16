"""Print the pipeline run history from the gold.run_log Delta table.

This is the local version of notebooks/run_history.py (which is the Databricks
notebook). It reads gold.run_log and prints the most recent runs and any failed
steps, so you can prove the run_log is real without a Databricks workspace.

Run with:  ./.venv/bin/python scripts/show_run_history.py
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import functions as F

from src import config
from src.delta_io import read_delta
from src.spark_session import get_spark


def main():
    path = config.delta_path(config.GOLD_SCHEMA, "run_log")
    if not os.path.exists(path):
        print(f"run_log not found at: {path}")
        print("Run `make pipeline` first to create some run history.")
        sys.exit(1)

    spark = get_spark("show_run_history")
    run_log = read_delta(spark, config.GOLD_SCHEMA, "run_log")

    total_rows = run_log.count()
    runs = [r["run_id"] for r in
            run_log.select("run_id").distinct().orderBy(F.col("run_id").desc()).collect()]

    print(f"gold.run_log: {total_rows} step row(s) across {len(runs)} run(s)\n")

    # show the step rows for the most recent few runs
    recent = runs[:5]
    print("--- Recent runs (most recent first) ---")
    rows = (
        run_log.filter(F.col("run_id").isin(recent))
        .orderBy(F.col("run_id").desc(), F.col("start_time").asc())
        .collect()
    )
    for r in rows:
        err = "" if r["error_message"] is None else "  <- " + r["error_message"].splitlines()[-1]
        print(
            f"{r['run_id']}  {r['step_name']:10s} {r['status']:8s} "
            f"{r['duration_s']:7.1f}s{err}"
        )

    # show failures across all history
    failures = run_log.filter(F.col("status") == "failed").orderBy("run_id").collect()
    print(f"\n--- Failed steps (all history): {len(failures)} ---")
    if not failures:
        print("(none)")
    else:
        for r in failures:
            first_line = r["error_message"].splitlines()[-1] if r["error_message"] else ""
            print(f"{r['run_id']}  {r['step_name']:10s}  error: {first_line}")

    spark.stop()


if __name__ == "__main__":
    main()
