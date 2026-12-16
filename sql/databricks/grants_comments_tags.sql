-- Unity Catalog grants, comments, and classification tags for the medallion
-- migration mart.
--
-- ============================================================================
-- PARTIALLY APPLIED ON DATABRICKS UNITY CATALOG — 2026-12-16 (Free Edition).
-- Some statements below were run against the `medallion` catalog after the job's
-- first successful run, to satisfy PROJECT.md BUILD item 2 ("document grants,
-- comments, and classification tags where Unity Catalog supports them").
-- Referenced from notebooks/gold.py and docs/what_ran_where.md.
--
-- What ran on 2026-12-16 (verified in information_schema):
--   * Section 1: the `GRANT USE CATALOG ON CATALOG medallion TO `account users``
--     grant (one grant).
--   * Section 2: all 5 COMMENTs — the 3 table comments (fact_orders, dim_customer,
--     dim_product) and the 2 column comments (fact_orders.primary_seller_id,
--     dim_date.date_key).
--   * Section 3: exactly 3 tags — the PII tags on
--     dim_customer.customer_unique_id and dim_customer.customer_city, and the
--     table-level tags on fact_orders (data_domain=sales, layer=gold).
--
-- What did NOT run (and why):
--   * The group-scoped grants to `data-readers` / `data-engineers` (the rest of
--     Section 1). A single-user Free Edition workspace has no such groups, so
--     these are left here as the statements a multi-user workspace would run.
--   * The 3 remaining tag statements in Section 3 — on
--     dim_customer.customer_zip_code_prefix, dim_seller.seller_city, and
--     dim_seller.seller_zip_code_prefix — kept as further examples.
-- ============================================================================
--
-- Run these against the `medallion` catalog once the bronze/silver/gold schemas
-- and tables exist (i.e. after the job's first successful run).


-- ----------------------------------------------------------------------------
-- 1. GRANTS
-- ----------------------------------------------------------------------------
-- Principle of least privilege: everyone can see the catalog exists, but only
-- the gold (curated) schema is readable by a broad reader group. Bronze and
-- silver (raw / intermediate) stay restricted to the engineering group.

-- Let all account users traverse the catalog (needed before any lower grant).
GRANT USE CATALOG ON CATALOG medallion TO `account users`;

-- Gold: the curated mart. A read-only analyst/reader group can query it.
GRANT USE SCHEMA ON SCHEMA medallion.gold TO `data-readers`;
GRANT SELECT ON SCHEMA medallion.gold TO `data-readers`;

-- Bronze + silver: raw and intermediate data. Restricted to data engineers only
-- (readers are intentionally NOT granted here).
GRANT USE SCHEMA ON SCHEMA medallion.bronze TO `data-engineers`;
GRANT SELECT ON SCHEMA medallion.bronze TO `data-engineers`;
GRANT USE SCHEMA ON SCHEMA medallion.silver TO `data-engineers`;
GRANT SELECT ON SCHEMA medallion.silver TO `data-engineers`;

-- Engineers can also write to every layer (run the pipeline).
GRANT ALL PRIVILEGES ON SCHEMA medallion.bronze TO `data-engineers`;
GRANT ALL PRIVILEGES ON SCHEMA medallion.silver TO `data-engineers`;
GRANT ALL PRIVILEGES ON SCHEMA medallion.gold TO `data-engineers`;


-- ----------------------------------------------------------------------------
-- 2. COMMENTS (table- and column-level documentation in the catalog)
-- ----------------------------------------------------------------------------
COMMENT ON TABLE medallion.gold.fact_orders IS
  'Order-grain fact: one row per order_id. Measures (item_count, total_price, '
  'total_freight, total_payment) are summed over all line items / payments. '
  'Migrated from the legacy DuckDB star-schema mart; reconciled row-for-row.';

COMMENT ON TABLE medallion.gold.dim_customer IS
  'Customer dimension, one row per customer_id (99,441 rows).';

COMMENT ON TABLE medallion.gold.dim_product IS
  'Product dimension, one row per product_id. English category is null when the '
  'Portuguese category has no translation.';

-- A couple of column-level comments.
COMMENT ON COLUMN medallion.gold.fact_orders.primary_seller_id IS
  'Seller of the order''s first line item (smallest order_item_id). Null when '
  'the order has no line items.';

COMMENT ON COLUMN medallion.gold.dim_date.date_key IS
  'Integer surrogate key in yyyymmdd form, e.g. 20171002.';


-- ----------------------------------------------------------------------------
-- 3. CLASSIFICATION TAGS (governance tagging; requires UC tag support)
-- ----------------------------------------------------------------------------
-- Tag personal-ish columns as PII so they can be discovered and governed.
ALTER TABLE medallion.gold.dim_customer
  ALTER COLUMN customer_unique_id SET TAGS ('classification' = 'pii');
ALTER TABLE medallion.gold.dim_customer
  ALTER COLUMN customer_city SET TAGS ('classification' = 'pii');
ALTER TABLE medallion.gold.dim_customer
  ALTER COLUMN customer_zip_code_prefix SET TAGS ('classification' = 'pii');
ALTER TABLE medallion.gold.dim_seller
  ALTER COLUMN seller_city SET TAGS ('classification' = 'pii');
ALTER TABLE medallion.gold.dim_seller
  ALTER COLUMN seller_zip_code_prefix SET TAGS ('classification' = 'pii');

-- A table-level tag example (marks the whole table's data domain).
ALTER TABLE medallion.gold.fact_orders
  SET TAGS ('data_domain' = 'sales', 'layer' = 'gold');
