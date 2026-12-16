# Fulfillment star schema — shared contract

This is the single design that BOTH platforms must implement:

- the **legacy** mart, built on DuckDB (see `sql/legacy/` and `scripts/build_legacy.py`), and
- the later **Databricks gold** layer.

They build the same 5 tables with the same grain, columns, keys and measures, so
the migration can be reconciled table-by-table. If the design ever changes, change
it here first, then update both sides.

Source data is the public Olist Brazilian e-commerce dataset (the raw CSVs in
`data/raw`). Row counts referenced below come from `docs/data_profile.md`.

## Grain

- **`fact_orders` grain = one row per `order_id`** (order grain).
- Each dimension is one row per natural key (one date, one customer, one seller,
  one product).

## dim_date

One row per distinct calendar date that appears as an **order purchase date**
(the date part of `orders.order_purchase_timestamp`).

| Column | Type | Notes |
| --- | --- | --- |
| date_key | INT | Primary key. `yyyymmdd`, e.g. 20171002. |
| full_date | DATE | The calendar date. |
| year | INT | e.g. 2017. |
| month | INT | 1–12. |
| day | INT | Day of month, 1–31. |
| day_of_week | INT | ISO weekday: 1 = Monday … 7 = Sunday. |
| month_name | VARCHAR | English month name, e.g. "October". |

## dim_customer

One row per `customer_id` (from `olist_customers_dataset.csv`).

| Column | Type | Notes |
| --- | --- | --- |
| customer_id | VARCHAR | Primary key. |
| customer_unique_id | VARCHAR | The person behind possibly several customer_ids. |
| customer_city | VARCHAR | |
| customer_state | VARCHAR | 2-letter Brazilian state. |
| customer_zip_code_prefix | VARCHAR | Kept as text to preserve leading zeros. |

## dim_seller

One row per `seller_id` (from `olist_sellers_dataset.csv`).

| Column | Type | Notes |
| --- | --- | --- |
| seller_id | VARCHAR | Primary key. |
| seller_city | VARCHAR | |
| seller_state | VARCHAR | 2-letter Brazilian state. |
| seller_zip_code_prefix | VARCHAR | Kept as text to preserve leading zeros. |

## dim_product

One row per `product_id` (from `olist_products_dataset.csv`), with the English
category name joined in from `product_category_name_translation.csv`.

| Column | Type | Notes |
| --- | --- | --- |
| product_id | VARCHAR | Primary key. |
| product_category_name | VARCHAR | Original Portuguese category (can be null in the raw data). |
| product_category_name_english | VARCHAR | From the translation file; **null if no match**. |
| product_weight_g | INT | |
| product_length_cm | INT | |
| product_height_cm | INT | |
| product_width_cm | INT | |

## fact_orders

One row per `order_id` (from `olist_orders_dataset.csv`).

| Column | Type | Role | Notes |
| --- | --- | --- | --- |
| order_id | VARCHAR | PK, degenerate dimension | |
| customer_id | VARCHAR | FK → dim_customer | |
| order_purchase_date_key | INT | FK → dim_date | `yyyymmdd` of the purchase date. |
| primary_seller_id | VARCHAR | FK → dim_seller | Seller of the order's first line item (see below). Null if the order has no items. |
| primary_product_id | VARCHAR | FK → dim_product | Product of the order's first line item (see below). Null if the order has no items. |
| order_status | VARCHAR | degenerate dimension | e.g. delivered, shipped, canceled. |
| item_count | INT | measure | Count of `order_items` rows for the order (0 if none). |
| total_price | DECIMAL/DOUBLE | measure | SUM of `order_items.price` (0 if none). |
| total_freight | DECIMAL/DOUBLE | measure | SUM of `order_items.freight_value` (0 if none). |
| total_payment | DECIMAL/DOUBLE | measure | SUM of `order_payments.payment_value` (0 if none). |

### "Primary" seller / product — a deliberate simplification

An order can have **several line items** (`olist_order_items_dataset.csv` has
112,650 rows for 99,441 orders), each with its own seller and product. The fact
is at **order grain**, so it can only hold one seller and one product per row.

We attach the **first line item's** seller and product to the order:

> primary = the row with the **smallest `order_item_id`** for that `order_id`.

This loses information about the other items on multi-item orders, so
`primary_seller_id` / `primary_product_id` should be read as "the lead item",
**not** "the only seller/product on the order".

Importantly, this choice does **not** affect the money/count totals: `item_count`,
`total_price`, `total_freight` and `total_payment` are still summed over **all**
line items / payments of the order. So reconciliation on those totals is
unaffected by which item we call "primary".

### Honest handling of missing related rows

Some orders have no `order_items` rows and/or no `order_payments` rows, but the
order still exists in `olist_orders_dataset.csv`. We keep the order row (grain =
every order) and handle the gaps like this:

- missing items → `item_count = 0`, `total_price = 0`, `total_freight = 0`, and
  `primary_seller_id` / `primary_product_id` are **null**.
- missing payments → `total_payment = 0`.

Because of this, `fact_orders` has exactly the same row count as the raw orders
table (99,441). A few fact rows legitimately carry zeros and null primary keys;
that is expected, not a bug.
