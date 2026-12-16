# Data dictionary

Every table the pipeline produces, grouped by layer. The gold star-schema section
is the source of truth copied from `docs/star_schema.md`; both the legacy DuckDB
mart and the Databricks gold layer implement it identically.

Local Delta files live under `data/lakehouse/<schema>/<table>`. On Databricks the
same tables are `medallion.<schema>.<table>` in Unity Catalog.

---

## Gold layer — the star-schema mart

The migrated mart. 5 tables, built by `src/gold.py`, reconciled against the legacy
DuckDB mart.

### fact_orders

**Grain: one row per `order_id` (order grain).** 99,441 rows. Every order from the
raw orders file is kept, even orders with no line items or no payments (those carry
zeros and null primary keys by design).

| Column | Type | Meaning |
| --- | --- | --- |
| order_id | VARCHAR | Primary key / degenerate dimension. The order. |
| customer_id | VARCHAR | FK to dim_customer. |
| order_purchase_date_key | INT | FK to dim_date. `yyyymmdd` of the purchase date. |
| primary_seller_id | VARCHAR | FK to dim_seller. Seller of the order's first line item (smallest order_item_id). Null if the order has no items. |
| primary_product_id | VARCHAR | FK to dim_product. Product of the order's first line item. Null if the order has no items. |
| order_status | VARCHAR | Degenerate dimension, e.g. delivered, shipped, canceled. |
| item_count | INT | Measure. Count of line items on the order (0 if none). |
| total_price | DOUBLE | Measure. Sum of all line-item prices (0 if none). |
| total_freight | DOUBLE | Measure. Sum of all line-item freight values (0 if none). |
| total_payment | DOUBLE | Measure. Sum of all payment values for the order (0 if none). |

### dim_customer

**Grain: one row per `customer_id`.** 99,441 rows.

| Column | Type | Meaning |
| --- | --- | --- |
| customer_id | VARCHAR | Primary key. |
| customer_unique_id | VARCHAR | The person behind possibly several customer_ids. |
| customer_city | VARCHAR | Customer city. |
| customer_state | VARCHAR | 2-letter Brazilian state code (uppercased). |
| customer_zip_code_prefix | VARCHAR | Zip prefix, kept as text to preserve leading zeros. |

### dim_seller

**Grain: one row per `seller_id`.** 3,095 rows.

| Column | Type | Meaning |
| --- | --- | --- |
| seller_id | VARCHAR | Primary key. |
| seller_city | VARCHAR | Seller city. |
| seller_state | VARCHAR | 2-letter Brazilian state code (uppercased). |
| seller_zip_code_prefix | VARCHAR | Zip prefix, kept as text to preserve leading zeros. |

### dim_product

**Grain: one row per `product_id`.** 32,951 rows.

| Column | Type | Meaning |
| --- | --- | --- |
| product_id | VARCHAR | Primary key. |
| product_category_name | VARCHAR | Original Portuguese category (can be null in the raw data). |
| product_category_name_english | VARCHAR | English category from the translation file. Null if there is no translation (623 rows). |
| product_weight_g | INT | Product weight in grams. |
| product_length_cm | INT | Product length in cm. |
| product_height_cm | INT | Product height in cm. |
| product_width_cm | INT | Product width in cm. |

### dim_date

**Grain: one row per distinct order-purchase calendar date.** 634 rows.

| Column | Type | Meaning |
| --- | --- | --- |
| date_key | INT | Primary key. `yyyymmdd`, e.g. 20171002. |
| full_date | DATE | The calendar date. |
| year | INT | Calendar year, e.g. 2017. |
| month | INT | Month number, 1-12. |
| day | INT | Day of month, 1-31. |
| day_of_week | INT | ISO weekday: 1 = Monday ... 7 = Sunday. |
| month_name | VARCHAR | English month name, e.g. "October". |

---

## Bronze layer — raw copies

One Delta table per raw CSV, written by `src/bronze.py`. Every value is kept as a
**string** (no typing yet); the CSV header is validated against an explicit schema
and a malformed row fails the read (`enforceSchema=False`, `mode=FAILFAST`). Two
housekeeping columns are added to every bronze table:

- `_source_file` (VARCHAR) — the CSV file name the row came from.
- `_load_timestamp` (TIMESTAMP) — when the row was loaded.

**Grain: one row per raw CSV row.** Bronze tables (with raw row counts):

| Table | Rows | Columns (all string) |
| --- | ---: | --- |
| bronze.orders | 99,441 | the 8 orders columns + housekeeping |
| bronze.order_items | 112,650 | the 7 order-items columns + housekeeping |
| bronze.order_payments | 103,886 | the 5 payments columns + housekeeping |
| bronze.order_reviews | 99,224 | the 7 reviews columns + housekeeping |
| bronze.customers | 99,441 | the 5 customers columns + housekeeping |
| bronze.sellers | 3,095 | the 4 sellers columns + housekeeping |
| bronze.products | 32,951 | the 9 products columns + housekeeping |
| bronze.geolocation | 1,000,163 | the 5 geolocation columns + housekeeping |
| bronze.category_translation | 71 | the 2 translation columns + housekeeping |

Column names per table are in `src/schemas.py` and `docs/data_profile.md`.

---

## Silver layer — typed and clean

Written by `src/silver.py` + `scripts/run_silver.py`. Each table is typed
(timestamps, ints, doubles), trimmed, standardized (state codes uppercased), and
deduplicated on its natural key. Only the **7 tables gold needs** are built as
silver; `geolocation` and `order_reviews` stay bronze-only because gold does not
use them. Each silver table keeps `_load_timestamp`.

**Grain: one row per natural key.** Silver tables and their natural keys:

| Table | Natural key | Notes |
| --- | --- | --- |
| silver.orders | order_id | timestamps typed; `order_purchase_timestamp` required |
| silver.order_items | (order_id, order_item_id) | price / freight typed to double |
| silver.order_payments | (order_id, payment_sequential) | payment_value typed to double |
| silver.customers | customer_id | state uppercased, zip kept as text |
| silver.sellers | seller_id | state uppercased, zip kept as text |
| silver.products | product_id | dimensions typed to int |
| silver.category_translation | product_category_name | Portuguese -> English map |

### silver.rejects

One combined table of rows that failed silver validation, with the reason. **0
rows in this build** — the raw Olist natural keys are all unique and non-null.

**Grain: one row per rejected source row.**

| Column | Type | Meaning |
| --- | --- | --- |
| source_table | VARCHAR | Which silver table the row was rejected from. |
| reject_reason | VARCHAR | Why: "null natural key", "duplicate natural key", or "null required column: ...". |
| key_value | VARCHAR | The natural-key value(s) of the rejected row, joined with `\|`. |
| _load_timestamp | TIMESTAMP | Load time carried over from bronze. |

---

## Operational tables (gold schema)

### gold.quality_results

One row per data quality check, written by `scripts/run_quality.py`. **32 checks in
this build, all passing** (~18 at the silver layer, ~14 at the gold layer). Checks
run at the silver and gold layers (nulls, uniqueness, referential integrity, value
ranges, accepted values).

The pipeline runs `run_quality.py --layer silver` right after silver (overwrites
the table) and `--layer gold` right after gold (appends), so the table ends up with
all 32 rows for the run. A standalone `make quality` runs `--layer all` and writes
all 32 at once (overwrite).

**Grain: one row per check per run.**

| Column | Type | Meaning |
| --- | --- | --- |
| layer | VARCHAR | "silver" or "gold". |
| table | VARCHAR | Table the check ran on. |
| check_name | VARCHAR | Short name of the specific check. |
| check_type | VARCHAR | not_null / unique / referential_integrity / value_range / accepted_values. |
| passed | BOOLEAN | True when the check found no problems. |
| observed | BIGINT | The failing row count (0 means all good). |
| details | VARCHAR | Human-readable note about what was checked. |
| run_timestamp | TIMESTAMP | When the check run happened. |

### gold.run_log

One row per pipeline step per run, appended by `src/pipeline.py` (history builds
up across runs). This is the failure-logging table.

**Grain: one row per step per run.**

| Column | Type | Meaning |
| --- | --- | --- |
| run_id | VARCHAR | Run identifier, e.g. `run_20261216_140000`. |
| step_name | VARCHAR | bronze / silver / quality_silver / gold / quality_gold / reconcile. |
| status | VARCHAR | success / failed (started is used in-flight). |
| start_time | TIMESTAMP | When the step started. |
| end_time | TIMESTAMP | When the step ended. |
| duration_s | DOUBLE | Step duration in seconds. |
| error_message | VARCHAR | Null on success; the tail of the error output on failure. |
