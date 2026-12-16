"""Tiny helpers for writing/reading the Delta tables of each layer.

Locally we emulate Unity Catalog's catalog.schema.table layout with one database
per schema (bronze / silver / gold) and store the files under data/lakehouse.
On Databricks the same code maps to medallion.<schema>.<table> in Unity Catalog.
"""

from src import config


def write_delta(spark, df, schema, table, mode="overwrite"):
    """Write a DataFrame as a Delta table for the given schema/table.

    Creates the database if needed and registers the table so it can be queried
    as <schema>.<table> (e.g. silver.orders), while the files live under
    data/lakehouse/<schema>/<table>.

    mode="overwrite" (default) replaces the table; mode="append" adds rows. For
    append we write straight to the Delta path (the local metastore is not
    persisted between separate processes, so a path write is reliable) and then
    make sure the table is registered.
    """
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {schema}")
    path = config.delta_path(schema, table)

    if mode == "append":
        df.write.format("delta").mode("append").save(path)
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {schema}.{table} USING DELTA LOCATION '{path}'"
        )
    else:
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .option("path", path)
            .saveAsTable(f"{schema}.{table}")
        )
    return path


def read_delta(spark, schema, table):
    """Read a Delta table written by write_delta back into a DataFrame."""
    return spark.read.format("delta").load(config.delta_path(schema, table))
