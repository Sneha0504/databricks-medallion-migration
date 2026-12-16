-- fact_orders: one row per order_id (order grain).
--
-- primary_seller_id / primary_product_id come from the order's FIRST line item
-- (smallest order_item_id). The money/count measures are summed over ALL line
-- items and ALL payments, so they are not affected by that "primary" choice.
--
-- Orders with no items keep item_count/total_price/total_freight = 0 and null
-- primary keys. Orders with no payments keep total_payment = 0. Either way the
-- order row is kept, so fact_orders has one row per order in the raw orders file.

CREATE OR REPLACE TABLE fact_orders AS
WITH items AS (
    SELECT *
    FROM read_csv_auto('${RAW_DIR}/olist_order_items_dataset.csv')
),
-- first line item per order (smallest order_item_id)
primary_item AS (
    SELECT order_id, product_id, seller_id
    FROM (
        SELECT
            order_id,
            product_id,
            seller_id,
            ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY order_item_id) AS rn
        FROM items
    )
    WHERE rn = 1
),
-- per-order totals over all items
item_totals AS (
    SELECT
        order_id,
        COUNT(*) AS item_count,
        SUM(price) AS total_price,
        SUM(freight_value) AS total_freight
    FROM items
    GROUP BY order_id
),
-- per-order payment total over all payment rows
payment_totals AS (
    SELECT
        order_id,
        SUM(payment_value) AS total_payment
    FROM read_csv_auto('${RAW_DIR}/olist_order_payments_dataset.csv')
    GROUP BY order_id
)
SELECT
    o.order_id,
    o.customer_id,
    CAST(strftime(CAST(o.order_purchase_timestamp AS DATE), '%Y%m%d') AS INTEGER)
        AS order_purchase_date_key,
    pi.seller_id  AS primary_seller_id,
    pi.product_id AS primary_product_id,
    o.order_status,
    COALESCE(it.item_count, 0)    AS item_count,
    COALESCE(it.total_price, 0)   AS total_price,
    COALESCE(it.total_freight, 0) AS total_freight,
    COALESCE(pt.total_payment, 0) AS total_payment
FROM read_csv_auto('${RAW_DIR}/olist_orders_dataset.csv') o
LEFT JOIN primary_item pi   ON o.order_id = pi.order_id
LEFT JOIN item_totals it    ON o.order_id = it.order_id
LEFT JOIN payment_totals pt ON o.order_id = pt.order_id;
