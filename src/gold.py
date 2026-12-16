"""Gold layer: the 5 star-schema tables, built from the silver DataFrames.

This implements docs/star_schema.md exactly, so the gold output reconciles
table-by-table with the legacy DuckDB mart (sql/legacy/). Each function is a
plain DataFrame-in / DataFrame-out transform.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F


def build_dim_date(orders):
    """One row per distinct order-purchase calendar date.

    date_key is yyyymmdd, day_of_week is ISO (1=Monday .. 7=Sunday).
    """
    dates = (
        orders.select(F.to_date("order_purchase_timestamp").alias("full_date"))
        .where(F.col("full_date").isNotNull())
        .distinct()
    )
    return dates.select(
        F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("full_date"),
        F.year("full_date").alias("year"),
        F.month("full_date").alias("month"),
        F.dayofmonth("full_date").alias("day"),
        # weekday() is 0=Monday..6=Sunday, so +1 gives ISO 1=Monday..7=Sunday
        (F.expr("weekday(full_date)") + 1).cast("int").alias("day_of_week"),
        F.date_format("full_date", "MMMM").alias("month_name"),
    )


def build_dim_customer(customers):
    """One row per customer_id."""
    return customers.select(
        "customer_id",
        "customer_unique_id",
        "customer_city",
        "customer_state",
        "customer_zip_code_prefix",
    )


def build_dim_seller(sellers):
    """One row per seller_id."""
    return sellers.select(
        "seller_id",
        "seller_city",
        "seller_state",
        "seller_zip_code_prefix",
    )


def build_dim_product(products, category_translation):
    """One row per product_id, with the English category name joined in.

    product_category_name_english is null when the category has no translation
    (or the product has no category).
    """
    t = category_translation.select(
        "product_category_name", "product_category_name_english"
    )
    return (
        products.join(t, on="product_category_name", how="left")
        .select(
            "product_id",
            "product_category_name",
            "product_category_name_english",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        )
    )


def build_fact_orders(orders, order_items, order_payments):
    """One row per order_id (order grain).

    primary_seller_id / primary_product_id come from the order's first line item
    (smallest order_item_id). The measures are summed over ALL items / payments.
    Orders with no items keep zeros and null primary keys; orders with no
    payments keep total_payment = 0. Every order row is kept.
    """
    # first line item per order (smallest order_item_id)
    w = Window.partitionBy("order_id").orderBy(F.col("order_item_id").asc())
    primary_item = (
        order_items.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(
            "order_id",
            F.col("seller_id").alias("primary_seller_id"),
            F.col("product_id").alias("primary_product_id"),
        )
    )

    # per-order totals over all items
    item_totals = order_items.groupBy("order_id").agg(
        F.count(F.lit(1)).alias("item_count"),
        F.sum("price").alias("sum_price"),
        F.sum("freight_value").alias("sum_freight"),
    )

    # per-order payment total over all payment rows
    payment_totals = order_payments.groupBy("order_id").agg(
        F.sum("payment_value").alias("sum_payment")
    )

    return (
        orders.join(primary_item, on="order_id", how="left")
        .join(item_totals, on="order_id", how="left")
        .join(payment_totals, on="order_id", how="left")
        .select(
            "order_id",
            "customer_id",
            F.date_format("order_purchase_timestamp", "yyyyMMdd")
            .cast("int")
            .alias("order_purchase_date_key"),
            "primary_seller_id",
            "primary_product_id",
            "order_status",
            F.coalesce("item_count", F.lit(0)).cast("int").alias("item_count"),
            F.coalesce("sum_price", F.lit(0.0)).alias("total_price"),
            F.coalesce("sum_freight", F.lit(0.0)).alias("total_freight"),
            F.coalesce("sum_payment", F.lit(0.0)).alias("total_payment"),
        )
    )
