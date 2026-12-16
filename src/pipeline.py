"""Local job runner for the whole medallion pipeline + the run_log table.

This is the local stand-in for the scheduled Databricks job. It runs the steps
in order:

    bronze -> silver -> quality(silver) -> gold -> quality(gold) -> reconcile

so silver is quality-checked right after silver is built and gold is
quality-checked right after gold is built (quality reads the tables of the layer
it checks, so it has to run after that layer, not before gold exists).

It records one row per step per run in the run_log Delta table
(gold.run_log, i.e. medallion.gold.run_log on Databricks). Rows are APPENDED, so
history builds up across runs.

Each step is just one of the existing scripts/run_*.py scripts, run as a separate
process (the same way a Databricks job runs each task separately). If a step
fails (non-zero exit code) we log it as 'failed' with the error message and stop
the run instead of carrying on with stale data.

The run_log write is the only Spark work this module does itself; the heavy
lifting happens inside the step scripts.
"""

import datetime
import os
import subprocess
import sys

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src import config
from src.spark_session import get_spark

ROOT_DIR = config.ROOT_DIR
SCRIPTS_DIR = os.path.join(ROOT_DIR, "scripts")

# schema for the run_log table (one row per step per run)
RUN_LOG_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("step_name", StringType()),
    StructField("status", StringType()),          # started / success / failed
    StructField("start_time", TimestampType()),
    StructField("end_time", TimestampType()),
    StructField("duration_s", DoubleType()),
    StructField("error_message", StringType()),   # null on success
])


def build_steps(simulate_failure=False):
    """Return the ordered list of (step_name, command) for the pipeline.

    Each command is run as its own process. When simulate_failure is True the
    first step is pointed at a missing input file instead of the real bronze
    script, so we get a real 'failed' row (with an error message) in run_log to
    prove failure logging works. The later steps are never reached because the
    run stops on the first failure.
    """
    quality_py = os.path.join(SCRIPTS_DIR, "run_quality.py")
    steps = [
        ("bronze", [sys.executable, os.path.join(SCRIPTS_DIR, "run_bronze.py")]),
        ("silver", [sys.executable, os.path.join(SCRIPTS_DIR, "run_silver.py")]),
        ("quality_silver", [sys.executable, quality_py, "--layer", "silver"]),
        ("gold", [sys.executable, os.path.join(SCRIPTS_DIR, "run_gold.py")]),
        ("quality_gold", [sys.executable, quality_py, "--layer", "gold"]),
        ("reconcile", [sys.executable, os.path.join(SCRIPTS_DIR, "reconcile.py")]),
    ]

    if simulate_failure:
        # Point the bronze step at a file that does not exist. This raises a
        # real FileNotFoundError, exits non-zero, and gives us an honest error
        # message to store - the same thing that would happen if the raw CSVs
        # were missing on a real run.
        missing = os.path.join(config.RAW_DIR, "this_file_does_not_exist.csv")
        steps[0] = (
            "bronze",
            [sys.executable, "-c", f"open({missing!r})"],
        )

    return steps


def run_step(step_name, command):
    """Run one step as a subprocess and return a run_log row dict.

    On success error_message is None. On failure it holds the tail of the
    process output so the failed row in run_log is actually useful.
    """
    start = datetime.datetime.now()
    print(f"\n==> step '{step_name}' started")

    result = subprocess.run(
        command,
        cwd=ROOT_DIR,
        capture_output=True,
        text=True,
    )

    end = datetime.datetime.now()
    duration = (end - start).total_seconds()

    if result.returncode == 0:
        status = "success"
        error_message = None
        print(f"<== step '{step_name}' success ({duration:.1f}s)")
    else:
        status = "failed"
        # keep the last ~1500 chars of stderr (or stdout) as the error message
        output = (result.stderr or result.stdout or "").strip()
        error_message = output[-1500:] if output else f"exit code {result.returncode}"
        print(f"<== step '{step_name}' FAILED ({duration:.1f}s), exit {result.returncode}")

    return {
        "run_id": None,          # filled in by run_pipeline
        "step_name": step_name,
        "status": status,
        "start_time": start,
        "end_time": end,
        "duration_s": duration,
        "error_message": error_message,
    }


def append_run_log(rows):
    """Append the given run_log rows to gold.run_log (Delta, append mode).

    We append straight to the Delta path (not saveAsTable) because the local
    metastore is not persisted between separate pipeline processes, and append to
    a path works regardless. We then register the table so it can also be queried
    as gold.run_log (medallion.gold.run_log on Databricks, where the metastore
    does persist). The rest of the project reads run_log by path via read_delta.
    """
    spark = get_spark("run_pipeline_log")
    try:
        path = config.delta_path(config.GOLD_SCHEMA, "run_log")
        df = spark.createDataFrame(rows, RUN_LOG_SCHEMA)
        df.write.format("delta").mode("append").save(path)

        spark.sql(f"CREATE DATABASE IF NOT EXISTS {config.GOLD_SCHEMA}")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {config.GOLD_SCHEMA}.run_log "
            f"USING DELTA LOCATION '{path}'"
        )
    finally:
        spark.stop()


def run_pipeline(simulate_failure=False):
    """Run the whole pipeline in order, logging each step to run_log.

    Returns True if every step succeeded, False if a step failed (in which case
    the run stops at the first failure). The run_log rows are always written,
    including the failed row, before returning.
    """
    run_id = datetime.datetime.now().strftime("run_%Y%m%d_%H%M%S")
    print(f"=== pipeline run {run_id} (simulate_failure={simulate_failure}) ===")

    steps = build_steps(simulate_failure)
    rows = []
    ok = True

    for step_name, command in steps:
        row = run_step(step_name, command)
        row["run_id"] = run_id
        rows.append(row)
        if row["status"] == "failed":
            ok = False
            print(f"\nStopping run {run_id}: step '{step_name}' failed.")
            break

    # always record what happened (even the failed row) so history is complete
    append_run_log(rows)
    print(f"\nLogged {len(rows)} step row(s) to gold.run_log for run {run_id}.")

    return ok
