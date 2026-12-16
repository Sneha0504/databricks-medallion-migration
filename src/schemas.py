"""Explicit (enforced) schemas for the 9 raw Olist CSVs.

Bronze reads each file with the schema below instead of inferring it. Because
bronze reads with enforceSchema=False, the CSV header names (and their count/
order) are validated against these schemas, and with mode=FAILFAST a malformed
row fails the read instead of being silently padded or dropped. Every column
stays a string on purpose: the real typing (numbers, timestamps) happens in the
silver layer, so bronze is a faithful raw copy with only the structure checked.

Each schema lists the columns in the same order they appear in the CSV header.
"""

from pyspark.sql.types import StringType, StructField, StructType


def _all_strings(columns):
    """Small helper: build a StructType where every column is a string."""
    return StructType([StructField(c, StringType(), True) for c in columns])


# One entry per logical table name (matches config.RAW_FILES keys).
RAW_SCHEMAS = {
    "orders": _all_strings([
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]),
    "order_items": _all_strings([
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value",
    ]),
    "order_payments": _all_strings([
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
    ]),
    "order_reviews": _all_strings([
        "review_id",
        "order_id",
        "review_score",
        "review_comment_title",
        "review_comment_message",
        "review_creation_date",
        "review_answer_timestamp",
    ]),
    "customers": _all_strings([
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
    ]),
    "sellers": _all_strings([
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state",
    ]),
    "products": _all_strings([
        "product_id",
        "product_category_name",
        "product_name_lenght",        # note: original CSV misspells "length"
        "product_description_lenght",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
    ]),
    "geolocation": _all_strings([
        "geolocation_zip_code_prefix",
        "geolocation_lat",
        "geolocation_lng",
        "geolocation_city",
        "geolocation_state",
    ]),
    "category_translation": _all_strings([
        "product_category_name",
        "product_category_name_english",
    ]),
}
