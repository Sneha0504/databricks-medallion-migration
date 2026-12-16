"""Unit tests for the gold (star-schema) transforms on tiny fixtures."""

import datetime

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.gold import build_dim_date, build_dim_product, build_fact_orders

ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("order_status", StringType()),
    StructField("order_purchase_timestamp", TimestampType()),
])

ITEMS_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("order_item_id", IntegerType()),
    StructField("product_id", StringType()),
    StructField("seller_id", StringType()),
    StructField("price", DoubleType()),
    StructField("freight_value", DoubleType()),
])

PAYMENTS_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("payment_value", DoubleType()),
])

PRODUCTS_SCHEMA = StructType([
    StructField("product_id", StringType()),
    StructField("product_category_name", StringType()),
    StructField("product_weight_g", IntegerType()),
    StructField("product_length_cm", IntegerType()),
    StructField("product_height_cm", IntegerType()),
    StructField("product_width_cm", IntegerType()),
])

TRANSLATION_SCHEMA = StructType([
    StructField("product_category_name", StringType()),
    StructField("product_category_name_english", StringType()),
])


def test_fact_orders_totals_and_primary_and_empty_order(spark):
    # o1: 3 items from 2 sellers (s1, s2), 2 payments.
    # o2: an order with NO items and NO payments (kept with zeros / null ids).
    orders = spark.createDataFrame(
        [
            ("o1", "c1", "delivered", datetime.datetime(2017, 10, 2, 10, 0, 0)),
            ("o2", "c2", "delivered", datetime.datetime(2017, 10, 3, 10, 0, 0)),
        ],
        ORDERS_SCHEMA,
    )
    items = spark.createDataFrame(
        [
            ("o1", 1, "p1", "s1", 10.0, 1.0),
            ("o1", 2, "p2", "s2", 20.0, 2.0),
            ("o1", 3, "p3", "s1", 30.0, 3.0),
        ],
        ITEMS_SCHEMA,
    )
    payments = spark.createDataFrame(
        [
            ("o1", 25.0),
            ("o1", 35.0),
        ],
        PAYMENTS_SCHEMA,
    )

    fact = build_fact_orders(orders, items, payments)
    rows = {r["order_id"]: r for r in fact.collect()}

    # grain: exactly one row per order_id
    assert fact.count() == 2
    assert fact.select("order_id").distinct().count() == 2

    o1 = rows["o1"]
    assert o1["item_count"] == 3
    assert o1["total_price"] == 60.0          # 10 + 20 + 30
    assert o1["total_freight"] == 6.0         # 1 + 2 + 3
    assert o1["total_payment"] == 60.0        # 25 + 35
    # primary comes from the smallest order_item_id (item 1 -> p1 / s1)
    assert o1["primary_seller_id"] == "s1"
    assert o1["primary_product_id"] == "p1"

    # order with no items is kept, with zeros and null primary ids
    o2 = rows["o2"]
    assert o2["item_count"] == 0
    assert o2["total_price"] == 0.0
    assert o2["total_freight"] == 0.0
    assert o2["total_payment"] == 0.0
    assert o2["primary_seller_id"] is None
    assert o2["primary_product_id"] is None


def test_dim_date_key_and_iso_weekday(spark):
    orders = spark.createDataFrame(
        [("o1", "c1", "delivered", datetime.datetime(2017, 10, 2, 10, 0, 0))],
        ORDERS_SCHEMA,
    )
    row = build_dim_date(orders).collect()[0]

    # date_key is the yyyymmdd integer
    assert row["date_key"] == 20171002
    # 2017-10-02 is a Monday -> ISO day_of_week == 1
    assert row["day_of_week"] == 1


def test_dim_product_left_join_null_when_no_translation(spark):
    products = spark.createDataFrame(
        [
            ("p1", "beleza", 100, 10, 10, 10),
            ("p2", "sem_traducao", 200, 20, 20, 20),
        ],
        PRODUCTS_SCHEMA,
    )
    translation = spark.createDataFrame(
        [("beleza", "beauty")],
        TRANSLATION_SCHEMA,
    )

    rows = {r["product_id"]: r for r in build_dim_product(products, translation).collect()}

    # matched category gets the English name
    assert rows["p1"]["product_category_name_english"] == "beauty"
    # unmatched category stays null (left join)
    assert rows["p2"]["product_category_name_english"] is None
