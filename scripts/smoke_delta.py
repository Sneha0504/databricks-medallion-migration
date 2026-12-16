"""Smoke test: prove local PySpark + delta-spark can write/read a Delta table.

Creates a tiny DataFrame, writes it as a Delta table under data/lakehouse,
reads it back, prints the row count, and checks that the _delta_log exists.

Run with:  ./.venv/bin/python scripts/smoke_delta.py
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src import config
from src.spark_session import get_spark


def main():
    spark = get_spark("smoke_delta")

    data = [(1, "alpha"), (2, "beta"), (3, "gamma")]
    df = spark.createDataFrame(data, ["id", "label"])

    table_dir = os.path.join(config.LAKEHOUSE_DIR, "smoke", "smoke_table")
    df.write.format("delta").mode("overwrite").save(table_dir)

    read_back = spark.read.format("delta").load(table_dir)
    count = read_back.count()

    delta_log = os.path.join(table_dir, "_delta_log")
    log_exists = os.path.isdir(delta_log)

    print(f"Wrote Delta table to: {table_dir}")
    print(f"Rows read back: {count}")
    print(f"_delta_log exists: {log_exists}")
    read_back.show()

    spark.stop()

    if count == 3 and log_exists:
        print("SMOKE TEST PASSED")
    else:
        print("SMOKE TEST FAILED")
        sys.exit(1)


if __name__ == "__main__":
    main()
