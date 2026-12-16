"""Bronze runner: read all 9 raw CSVs and write them as Delta bronze tables.

Each table lands at data/lakehouse/bronze/<name> and is registered as
bronze.<name> (maps to medallion.bronze.<name> on Databricks).

Run with:  ./.venv/bin/python scripts/run_bronze.py
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src import config
from src.bronze import read_raw_csv
from src.delta_io import write_delta
from src.spark_session import get_spark


def main():
    spark = get_spark("run_bronze")

    print("--- Bronze row counts ---")
    for name in config.RAW_FILES:
        df = read_raw_csv(spark, name, config.raw_path(name))
        write_delta(spark, df, config.BRONZE_SCHEMA, name)
        n = spark.read.format("delta").load(
            config.delta_path(config.BRONZE_SCHEMA, name)
        ).count()
        print(f"bronze.{name:22s} {n:>10,}")

    spark.stop()
    print("BRONZE DONE")


if __name__ == "__main__":
    main()
