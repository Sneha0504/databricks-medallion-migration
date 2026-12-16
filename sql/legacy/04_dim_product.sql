-- dim_product: one row per product_id, with the English category name joined
-- in from the translation file. product_category_name_english is null when the
-- category has no translation (or the product has no category at all).

CREATE OR REPLACE TABLE dim_product AS
SELECT
    p.product_id,
    p.product_category_name,
    t.product_category_name_english,
    CAST(p.product_weight_g AS INTEGER) AS product_weight_g,
    CAST(p.product_length_cm AS INTEGER) AS product_length_cm,
    CAST(p.product_height_cm AS INTEGER) AS product_height_cm,
    CAST(p.product_width_cm AS INTEGER) AS product_width_cm
FROM read_csv_auto('${RAW_DIR}/olist_products_dataset.csv') p
LEFT JOIN read_csv_auto('${RAW_DIR}/product_category_name_translation.csv') t
    ON p.product_category_name = t.product_category_name;
