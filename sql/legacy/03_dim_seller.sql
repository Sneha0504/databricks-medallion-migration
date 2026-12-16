-- dim_seller: one row per seller_id.
-- zip code prefix is kept as text so leading zeros are preserved.

CREATE OR REPLACE TABLE dim_seller AS
SELECT
    seller_id,
    seller_city,
    seller_state,
    CAST(seller_zip_code_prefix AS VARCHAR) AS seller_zip_code_prefix
FROM read_csv_auto('${RAW_DIR}/olist_sellers_dataset.csv');
