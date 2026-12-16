"""Silver layer: typed, standardized, deduplicated tables + a rejects table.

Each "clean_*" function takes a bronze DataFrame and returns a typed/standardized
DataFrame (it does NOT drop rows). The "validate" function then splits a table
into (clean, rejects) on its natural key and a few simple rules.

We build silver for the 7 tables gold needs: orders, order_items,
order_payments, customers, sellers, products, category_translation.
geolocation and order_reviews stay bronze-only because gold does not use them.

All functions are plain DataFrame-in / DataFrame-out so they can be unit tested
locally without any Delta writes.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F


# --- small reusable helpers ------------------------------------------------

def _trim(col):
    """Trim a string column (nulls stay null)."""
    return F.trim(F.col(col))


def _cast(col, dtype):
    """try_cast a column to dtype so behavior matches whether ANSI mode is off
    (local) or on (Databricks): a bad value becomes null instead of crashing the
    job. On this data no values change, but try_cast keeps the two platforms the
    same.
    """
    return F.expr(f"try_cast(`{col}` as {dtype})")


def _state(col):
    """Standardize a 2-letter state code: trim + uppercase."""
    return F.upper(F.trim(F.col(col)))


# --- per-table type/standardize transforms ---------------------------------
# These keep the _load_timestamp column so rejects can carry a load time.

def clean_orders(df):
    return df.select(
        _trim("order_id").alias("order_id"),
        _trim("customer_id").alias("customer_id"),
        _trim("order_status").alias("order_status"),
        _cast("order_purchase_timestamp", "timestamp").alias("order_purchase_timestamp"),
        _cast("order_approved_at", "timestamp").alias("order_approved_at"),
        _cast("order_delivered_carrier_date", "timestamp").alias("order_delivered_carrier_date"),
        _cast("order_delivered_customer_date", "timestamp").alias("order_delivered_customer_date"),
        _cast("order_estimated_delivery_date", "timestamp").alias("order_estimated_delivery_date"),
        F.col("_load_timestamp"),
    )


def clean_order_items(df):
    return df.select(
        _trim("order_id").alias("order_id"),
        _cast("order_item_id", "int").alias("order_item_id"),
        _trim("product_id").alias("product_id"),
        _trim("seller_id").alias("seller_id"),
        _cast("shipping_limit_date", "timestamp").alias("shipping_limit_date"),
        _cast("price", "double").alias("price"),
        _cast("freight_value", "double").alias("freight_value"),
        F.col("_load_timestamp"),
    )


def clean_order_payments(df):
    return df.select(
        _trim("order_id").alias("order_id"),
        _cast("payment_sequential", "int").alias("payment_sequential"),
        _trim("payment_type").alias("payment_type"),
        _cast("payment_installments", "int").alias("payment_installments"),
        _cast("payment_value", "double").alias("payment_value"),
        F.col("_load_timestamp"),
    )


def clean_customers(df):
    return df.select(
        _trim("customer_id").alias("customer_id"),
        _trim("customer_unique_id").alias("customer_unique_id"),
        # zip prefix stays a string to keep any leading zeros
        _trim("customer_zip_code_prefix").alias("customer_zip_code_prefix"),
        _trim("customer_city").alias("customer_city"),
        _state("customer_state").alias("customer_state"),
        F.col("_load_timestamp"),
    )


def clean_sellers(df):
    return df.select(
        _trim("seller_id").alias("seller_id"),
        _trim("seller_zip_code_prefix").alias("seller_zip_code_prefix"),
        _trim("seller_city").alias("seller_city"),
        _state("seller_state").alias("seller_state"),
        F.col("_load_timestamp"),
    )


def clean_products(df):
    return df.select(
        _trim("product_id").alias("product_id"),
        _trim("product_category_name").alias("product_category_name"),
        _cast("product_weight_g", "int").alias("product_weight_g"),
        _cast("product_length_cm", "int").alias("product_length_cm"),
        _cast("product_height_cm", "int").alias("product_height_cm"),
        _cast("product_width_cm", "int").alias("product_width_cm"),
        F.col("_load_timestamp"),
    )


def clean_category_translation(df):
    return df.select(
        _trim("product_category_name").alias("product_category_name"),
        _trim("product_category_name_english").alias("product_category_name_english"),
        F.col("_load_timestamp"),
    )


# --- validation / rejects --------------------------------------------------

# One row per silver table describing how to validate it.
#   key_cols      - the natural key
#   required_cols - extra columns that must not be null (beyond the key)
SILVER_SPECS = {
    "orders": {"key_cols": ["order_id"], "required_cols": ["order_purchase_timestamp"]},
    "order_items": {"key_cols": ["order_id", "order_item_id"], "required_cols": []},
    "order_payments": {"key_cols": ["order_id", "payment_sequential"], "required_cols": []},
    "customers": {"key_cols": ["customer_id"], "required_cols": []},
    "sellers": {"key_cols": ["seller_id"], "required_cols": []},
    "products": {"key_cols": ["product_id"], "required_cols": []},
    "category_translation": {"key_cols": ["product_category_name"], "required_cols": []},
}

# The columns of the single combined rejects table.
REJECTS_COLUMNS = ["source_table", "reject_reason", "key_value", "_load_timestamp"]


def _as_reject(df, source_table, reason, key_cols):
    """Shape a set of bad rows into the combined rejects schema."""
    key_value = F.concat_ws("|", *[F.col(c).cast("string") for c in key_cols])
    return df.select(
        F.lit(source_table).alias("source_table"),
        F.lit(reason).alias("reject_reason"),
        key_value.alias("key_value"),
        F.col("_load_timestamp"),
    )


def validate(df, source_table, key_cols, required_cols=None):
    """Split a typed table into (clean, rejects) on its natural key.

    Rules, in order:
      1. null natural key          -> reject
      2. duplicate natural key     -> keep one copy, the extras are rejected
      3. null required column      -> reject (e.g. orders' purchase timestamp)
    Everything left over is clean. Returns (clean_df, rejects_df) where
    rejects_df has the fixed REJECTS_COLUMNS schema.
    """
    required_cols = required_cols or []

    # 1. null natural key
    null_key_cond = F.lit(False)
    for c in key_cols:
        null_key_cond = null_key_cond | F.col(c).isNull()

    null_key = df.filter(null_key_cond)
    with_key = df.filter(~null_key_cond)

    # 2. duplicate natural key: number the rows per key, keep rn == 1.
    # Order by ALL columns so the surviving row is deterministic (ordering by a
    # literal would pick an arbitrary survivor). There are 0 duplicates in this
    # data, so counts don't change; this is only about determinism.
    order_cols = [F.col(c).asc_nulls_last() for c in with_key.columns]
    w = Window.partitionBy(*key_cols).orderBy(*order_cols)
    numbered = with_key.withColumn("_rn", F.row_number().over(w))
    first_copy = numbered.filter(F.col("_rn") == 1).drop("_rn")
    dupes = numbered.filter(F.col("_rn") > 1).drop("_rn")

    # 3. null required column (checked on the kept copy only)
    required_cond = F.lit(False)
    for c in required_cols:
        required_cond = required_cond | F.col(c).isNull()

    missing_required = first_copy.filter(required_cond)
    clean = first_copy.filter(~required_cond)

    # build the combined rejects
    rejects = _as_reject(null_key, source_table, "null natural key", key_cols)
    rejects = rejects.unionByName(
        _as_reject(dupes, source_table, "duplicate natural key", key_cols)
    )
    if required_cols:
        reason = "null required column: " + ", ".join(required_cols)
        rejects = rejects.unionByName(
            _as_reject(missing_required, source_table, reason, key_cols)
        )

    return clean, rejects
