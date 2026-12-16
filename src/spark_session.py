"""Build a local SparkSession configured for Delta Lake.

This is what the pipeline and tests use so Delta tables behave the same
locally (via delta-spark) as they would on Databricks.
"""

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src import config


def get_spark(app_name="medallion"):
    """Return a local SparkSession with the Delta extension + catalog enabled."""
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.warehouse.dir", config.WAREHOUSE_DIR)
        # Pin the session timezone to UTC so local runs match Databricks
        # serverless (which runs in UTC) and timestamp casts are identical.
        .config("spark.sql.session.timeZone", "UTC")
        # Keep local runs quiet and reasonably small.
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
    )

    # configure_spark_with_delta_pip pulls in the matching Delta jars.
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
