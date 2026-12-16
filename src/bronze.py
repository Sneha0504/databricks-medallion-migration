"""Bronze layer: read a raw CSV with its enforced schema and tag it.

Bronze is a faithful raw copy. We read each file with the explicit schema from
schemas.py (no inferSchema). Because we pass enforceSchema=False, Spark checks
the CSV header against the schema field names (so a reordered/renamed column is
caught instead of silently loaded by position), and mode=FAILFAST makes a
malformed row fail the read loudly instead of being padded/dropped. Every value
is kept as a string, so bronze stays a faithful raw copy.

We then add two housekeeping columns:
  - _source_file: the name of the CSV the row came from
  - _load_timestamp: when the row was loaded

The real typing / cleaning happens later in silver.
"""

import os

from pyspark.sql import functions as F

from src.schemas import RAW_SCHEMAS


def read_raw_csv(spark, name, path):
    """Read one raw CSV into a bronze DataFrame.

    name  - logical table name (e.g. "orders"), used to pick the schema.
    path  - full path to the CSV file.
    """
    schema = RAW_SCHEMAS[name]

    reader = (
        spark.read.schema(schema)
        .option("header", True)
        # enforceSchema=False makes Spark validate the header names against the
        # schema (instead of loading columns blindly by position), and
        # mode=FAILFAST makes a malformed row fail the read loudly instead of
        # being silently padded/dropped by the default PERMISSIVE mode.
        .option("enforceSchema", False)
        .option("mode", "FAILFAST")
    )

    # olist_order_reviews has review comments with embedded newlines. Without
    # multiLine (and a matching escape) Spark splits them into extra rows, so
    # 99,224 reviews would read as ~104k. These options keep it at 99,224.
    if name == "order_reviews":
        reader = reader.option("multiLine", True).option("escape", '"')

    df = reader.csv(path)

    # add the housekeeping columns
    df = df.withColumn("_source_file", F.lit(os.path.basename(path)))
    df = df.withColumn("_load_timestamp", F.current_timestamp())
    return df
