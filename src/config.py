"""Central config: project paths and catalog/schema/table naming.

Kept deliberately simple - plain constants plus a few small helpers so the
rest of the project has one place to look up where things live and what
tables are called.
"""

import os

# --- Project paths ---------------------------------------------------------
# Resolve everything relative to the repo root (this file is in src/).
ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

DATA_DIR = os.path.join(ROOT_DIR, "data")
RAW_DIR = os.path.join(DATA_DIR, "raw")            # the 9 Olist CSVs live here
LAKEHOUSE_DIR = os.path.join(DATA_DIR, "lakehouse")  # Delta tables (bronze/silver/gold)
LEGACY_DIR = os.path.join(DATA_DIR, "legacy")        # DuckDB legacy star schema
WAREHOUSE_DIR = os.path.join(DATA_DIR, "spark-warehouse")  # local Spark warehouse

DOCS_DIR = os.path.join(ROOT_DIR, "docs")


# --- Catalog / schema naming ----------------------------------------------
# Mirrors Unity Catalog's catalog.schema.table layout so the code maps
# straight onto Databricks later.
CATALOG = "medallion"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"


# --- Raw CSV files ---------------------------------------------------------
# Logical name -> file name in data/raw. The logical names are what we use
# for bronze/silver table names too.
RAW_FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

# Gold star-schema tables (the migrated mart).
GOLD_TABLES = [
    "fact_orders",
    "dim_customer",
    "dim_seller",
    "dim_product",
    "dim_date",
]


# --- Small helpers ---------------------------------------------------------
def raw_path(name):
    """Full path to a raw CSV by its logical name (e.g. 'orders')."""
    return os.path.join(RAW_DIR, RAW_FILES[name])


def delta_path(schema, table):
    """Local directory where a Delta table is stored."""
    return os.path.join(LAKEHOUSE_DIR, schema, table)


def table_name(schema, table):
    """Fully-qualified catalog.schema.table name."""
    return f"{CATALOG}.{schema}.{table}"
