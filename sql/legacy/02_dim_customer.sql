-- dim_customer: one row per customer_id.
-- zip code prefix is kept as text so leading zeros are preserved.

CREATE OR REPLACE TABLE dim_customer AS
SELECT
    customer_id,
    customer_unique_id,
    customer_city,
    customer_state,
    CAST(customer_zip_code_prefix AS VARCHAR) AS customer_zip_code_prefix
FROM read_csv_auto('${RAW_DIR}/olist_customers_dataset.csv');
