"""End-to-end integration test: bronze -> silver -> gold on a tiny sample.

A small but internally-consistent fixture set is written as CSVs, read through
the bronze reader, cleaned/validated into silver, then built into the gold star
schema. We assert the gold invariants hold, and we round-trip the fact table
through Delta to prove delta-spark works inside the tests.
"""

from src.bronze import read_raw_csv
from src.gold import (
    build_dim_customer,
    build_dim_product,
    build_dim_seller,
    build_fact_orders,
)
from src.silver import (
    SILVER_SPECS,
    clean_category_translation,
    clean_customers,
    clean_order_items,
    clean_order_payments,
    clean_orders,
    clean_products,
    clean_sellers,
    validate,
)

# --- tiny, internally-consistent fixture CSVs ------------------------------

CUSTOMERS_CSV = (
    "customer_id,customer_unique_id,customer_zip_code_prefix,customer_city,customer_state\n"
    "c1,u1,01310,sao paulo,SP\n"
    "c2,u2,22000,rio de janeiro,RJ\n"
)

SELLERS_CSV = (
    "seller_id,seller_zip_code_prefix,seller_city,seller_state\n"
    "s1,04000,sao paulo,SP\n"
    "s2,30000,belo horizonte,MG\n"
)

PRODUCTS_CSV = (
    "product_id,product_category_name,product_name_lenght,product_description_lenght,"
    "product_photos_qty,product_weight_g,product_length_cm,product_height_cm,product_width_cm\n"
    "p1,beleza,10,100,1,500,20,10,15\n"
    "p2,sem_traducao,12,120,2,800,30,12,18\n"
)

TRANSLATION_CSV = (
    "product_category_name,product_category_name_english\n"
    "beleza,beauty\n"
)

ORDERS_CSV = (
    "order_id,customer_id,order_status,order_purchase_timestamp,order_approved_at,"
    "order_delivered_carrier_date,order_delivered_customer_date,order_estimated_delivery_date\n"
    "o1,c1,delivered,2017-10-02 10:00:00,,,,\n"
    "o2,c2,delivered,2017-10-03 10:00:00,,,,\n"
)

ITEMS_CSV = (
    "order_id,order_item_id,product_id,seller_id,shipping_limit_date,price,freight_value\n"
    "o1,1,p1,s1,2017-10-05 10:00:00,10.0,1.0\n"
    "o1,2,p2,s2,2017-10-05 10:00:00,20.0,2.0\n"
    "o1,3,p1,s1,2017-10-05 10:00:00,30.0,3.0\n"
    "o2,1,p1,s1,2017-10-06 10:00:00,50.0,5.0\n"
)

PAYMENTS_CSV = (
    "order_id,payment_sequential,payment_type,payment_installments,payment_value\n"
    "o1,1,credit_card,1,25.0\n"
    "o1,2,credit_card,1,35.0\n"
    "o2,1,credit_card,1,55.0\n"
)


def _write_all(tmp_path):
    files = {
        "customers": CUSTOMERS_CSV,
        "sellers": SELLERS_CSV,
        "products": PRODUCTS_CSV,
        "category_translation": TRANSLATION_CSV,
        "orders": ORDERS_CSV,
        "order_items": ITEMS_CSV,
        "order_payments": PAYMENTS_CSV,
    }
    paths = {}
    for name, content in files.items():
        p = tmp_path / f"{name}.csv"
        p.write_text(content)
        paths[name] = str(p)
    return paths


def _silver(bronze_df, clean_fn, table):
    """Clean + validate one table, return only the clean part."""
    spec = SILVER_SPECS[table]
    clean, _rejects = validate(
        clean_fn(bronze_df), table, spec["key_cols"], spec["required_cols"]
    )
    return clean


def test_bronze_to_gold_end_to_end(spark, tmp_path):
    paths = _write_all(tmp_path)

    # --- bronze: read each CSV with its enforced schema -------------------
    bronze = {
        name: read_raw_csv(spark, name, path) for name, path in paths.items()
    }

    # --- silver: clean + validate ----------------------------------------
    s_orders = _silver(bronze["orders"], clean_orders, "orders")
    s_items = _silver(bronze["order_items"], clean_order_items, "order_items")
    s_payments = _silver(bronze["order_payments"], clean_order_payments, "order_payments")
    s_customers = _silver(bronze["customers"], clean_customers, "customers")
    s_sellers = _silver(bronze["sellers"], clean_sellers, "sellers")
    s_products = _silver(bronze["products"], clean_products, "products")
    s_translation = _silver(
        bronze["category_translation"], clean_category_translation, "category_translation"
    )

    # --- gold -------------------------------------------------------------
    fact = build_fact_orders(s_orders, s_items, s_payments)
    dim_customer = build_dim_customer(s_customers)
    dim_seller = build_dim_seller(s_sellers)
    dim_product = build_dim_product(s_products, s_translation)

    # --- invariant: one fact row per order_id ----------------------------
    assert fact.count() == 2
    assert fact.select("order_id").distinct().count() == 2

    rows = {r["order_id"]: r for r in fact.collect()}

    # totals equal the fixture sums
    assert rows["o1"]["item_count"] == 3
    assert rows["o1"]["total_price"] == 60.0
    assert rows["o1"]["total_freight"] == 6.0
    assert rows["o1"]["total_payment"] == 60.0
    assert rows["o1"]["primary_seller_id"] == "s1"
    assert rows["o1"]["primary_product_id"] == "p1"

    assert rows["o2"]["item_count"] == 1
    assert rows["o2"]["total_price"] == 50.0
    assert rows["o2"]["total_payment"] == 55.0

    # --- invariant: all fact FKs resolve to the dimensions ---------------
    cust_keys = {r["customer_id"] for r in dim_customer.collect()}
    seller_keys = {r["seller_id"] for r in dim_seller.collect()}
    product_keys = {r["product_id"] for r in dim_product.collect()}

    for r in rows.values():
        assert r["customer_id"] in cust_keys
        assert r["primary_seller_id"] in seller_keys
        assert r["primary_product_id"] in product_keys

    # --- Delta round-trip: prove delta-spark works in tests --------------
    delta_dir = str(tmp_path / "fact_delta")
    fact.write.format("delta").mode("overwrite").save(delta_dir)
    read_back = spark.read.format("delta").load(delta_dir)
    assert read_back.count() == fact.count()
