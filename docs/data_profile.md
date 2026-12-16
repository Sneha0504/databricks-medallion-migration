# Data profile — raw Olist CSVs

Real row counts and columns for the 9 raw CSVs in `data/raw`,
read with Spark via `scripts/profile_data.py`.

Note: the CSVs are read with `multiLine=True`. `olist_order_reviews` has
review comments containing newlines; without `multiLine` Spark splits them
into extra rows (99,224 becomes 104,162). The bronze read must use the same
option.

| File | Rows | Columns |
| --- | ---: | ---: |
| olist_orders_dataset.csv | 99,441 | 8 |
| olist_order_items_dataset.csv | 112,650 | 7 |
| olist_order_payments_dataset.csv | 103,886 | 5 |
| olist_order_reviews_dataset.csv | 99,224 | 7 |
| olist_customers_dataset.csv | 99,441 | 5 |
| olist_sellers_dataset.csv | 3,095 | 4 |
| olist_products_dataset.csv | 32,951 | 9 |
| olist_geolocation_dataset.csv | 1,000,163 | 5 |
| product_category_name_translation.csv | 71 | 2 |

## olist_orders_dataset.csv

- rows: 99,441
- columns: order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date

## olist_order_items_dataset.csv

- rows: 112,650
- columns: order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value

## olist_order_payments_dataset.csv

- rows: 103,886
- columns: order_id, payment_sequential, payment_type, payment_installments, payment_value

## olist_order_reviews_dataset.csv

- rows: 99,224
- columns: review_id, order_id, review_score, review_comment_title, review_comment_message, review_creation_date, review_answer_timestamp

## olist_customers_dataset.csv

- rows: 99,441
- columns: customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state

## olist_sellers_dataset.csv

- rows: 3,095
- columns: seller_id, seller_zip_code_prefix, seller_city, seller_state

## olist_products_dataset.csv

- rows: 32,951
- columns: product_id, product_category_name, product_name_lenght, product_description_lenght, product_photos_qty, product_weight_g, product_length_cm, product_height_cm, product_width_cm

## olist_geolocation_dataset.csv

- rows: 1,000,163
- columns: geolocation_zip_code_prefix, geolocation_lat, geolocation_lng, geolocation_city, geolocation_state

## product_category_name_translation.csv

- rows: 71
- columns: product_category_name, product_category_name_english
