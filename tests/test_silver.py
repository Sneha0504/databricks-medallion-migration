"""Unit tests for the silver transforms.

The real Olist data is clean, so these tiny hand-made fixtures deliberately
include dirty rows (duplicates, null keys, untrimmed strings, junk numbers) to
actually exercise the dedup / standardize / type-cast logic.
"""

import datetime

from src.silver import (
    SILVER_SPECS,
    clean_customers,
    clean_order_items,
    validate,
)

# a fixed load timestamp so fixtures are deterministic
TS = datetime.datetime(2024, 1, 1, 0, 0, 0)

CUSTOMER_COLS = [
    "customer_id",
    "customer_unique_id",
    "customer_zip_code_prefix",
    "customer_city",
    "customer_state",
    "_load_timestamp",
]

ITEM_COLS = [
    "order_id",
    "order_item_id",
    "product_id",
    "seller_id",
    "shipping_limit_date",
    "price",
    "freight_value",
    "_load_timestamp",
]


def _validate_customers(df):
    spec = SILVER_SPECS["customers"]
    return validate(df, "customers", spec["key_cols"], spec["required_cols"])


def test_dedup_keeps_one_deterministic_survivor(spark):
    # two rows with the same natural key (c1); they differ only in city so the
    # survivor is deterministic (validate orders by all columns ascending).
    rows = [
        ("c1", "u1", "01310", "aaa", "sp", TS),
        ("c1", "u1", "01310", "bbb", "sp", TS),
    ]
    bronze = spark.createDataFrame(rows, CUSTOMER_COLS)
    clean, rejects = _validate_customers(clean_customers(bronze))

    # exactly one survivor in clean, and it is the smaller city ("aaa")
    clean_rows = clean.collect()
    assert len(clean_rows) == 1
    assert clean_rows[0]["customer_city"] == "aaa"

    # the extra copy is in rejects with a duplicate reason
    reject_rows = rejects.collect()
    assert len(reject_rows) == 1
    assert "duplicate" in reject_rows[0]["reject_reason"].lower()
    assert reject_rows[0]["key_value"] == "c1"


def test_null_key_goes_to_rejects(spark):
    rows = [
        ("c1", "u1", "01310", "sao paulo", "sp", TS),
        (None, "u2", "22000", "rio", "rj", TS),
    ]
    bronze = spark.createDataFrame(rows, CUSTOMER_COLS)
    clean, rejects = _validate_customers(clean_customers(bronze))

    assert clean.count() == 1
    reject_rows = rejects.collect()
    assert len(reject_rows) == 1
    assert "null" in reject_rows[0]["reject_reason"].lower()


def test_standardization_trim_state_and_zip(spark):
    rows = [
        ("c1", "u1", "01310", "  sao paulo  ", "sp", TS),
    ]
    bronze = spark.createDataFrame(rows, CUSTOMER_COLS)
    out = clean_customers(bronze).collect()[0]

    # untrimmed string gets trimmed
    assert out["customer_city"] == "sao paulo"
    # lowercase 2-letter state -> uppercase
    assert out["customer_state"] == "SP"
    # zip prefix keeps its leading zero and stays a string
    assert out["customer_zip_code_prefix"] == "01310"
    assert isinstance(out["customer_zip_code_prefix"], str)


def test_type_casting_valid_and_junk(spark):
    rows = [
        # valid numeric strings
        ("o1", "1", "p1", "s1", "2017-01-01 00:00:00", "10.5", "1.0", TS),
        # junk numbers -> null (try_cast), no crash
        ("o2", "x", "p2", "s2", "2017-01-01 00:00:00", "abc", "def", TS),
    ]
    bronze = spark.createDataFrame(rows, ITEM_COLS)
    out = {r["order_id"]: r for r in clean_order_items(bronze).collect()}

    # valid numeric strings cast to real numbers
    assert out["o1"]["order_item_id"] == 1
    assert out["o1"]["price"] == 10.5
    assert out["o1"]["freight_value"] == 1.0

    # junk strings become null instead of crashing
    assert out["o2"]["order_item_id"] is None
    assert out["o2"]["price"] is None
    assert out["o2"]["freight_value"] is None
