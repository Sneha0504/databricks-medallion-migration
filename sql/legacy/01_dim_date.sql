-- dim_date: one row per distinct order-purchase calendar date.
-- The purchase date is the date part of orders.order_purchase_timestamp.
-- ${RAW_DIR} is replaced by scripts/build_legacy.py with the real data/raw path.

CREATE OR REPLACE TABLE dim_date AS
WITH purchase_dates AS (
    SELECT DISTINCT CAST(order_purchase_timestamp AS DATE) AS full_date
    FROM read_csv_auto('${RAW_DIR}/olist_orders_dataset.csv')
    WHERE order_purchase_timestamp IS NOT NULL
)
SELECT
    CAST(strftime(full_date, '%Y%m%d') AS INTEGER) AS date_key,
    full_date,
    CAST(year(full_date) AS INTEGER)   AS year,
    CAST(month(full_date) AS INTEGER)  AS month,
    CAST(day(full_date) AS INTEGER)    AS day,
    CAST(isodow(full_date) AS INTEGER) AS day_of_week,  -- 1=Monday .. 7=Sunday
    monthname(full_date)               AS month_name
FROM purchase_dates
ORDER BY date_key;
