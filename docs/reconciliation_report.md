# Migration reconciliation report

Legacy (DuckDB) mart vs medallion gold (local Delta) layer. All numbers below
come from real runs: legacy from `data/legacy/legacy.duckdb` (read-only),
gold from the Delta tables under `data/lakehouse/gold`.

Each section shows a PASS/FAIL and the real numbers. Differences are
explained in plain language.

## 1. Row counts per table

| Table | Legacy | Gold | Match |
| --- | ---: | ---: | --- |
| fact_orders | 99,441 | 99,441 | PASS |
| dim_customer | 99,441 | 99,441 | PASS |
| dim_seller | 3,095 | 3,095 | PASS |
| dim_product | 32,951 | 32,951 | PASS |
| dim_date | 634 | 634 | PASS |

All five tables have identical row counts on both platforms.

## 2. Key totals

### 2a. Order counts by status

| Status | Legacy | Gold | Match |
| --- | ---: | ---: | --- |
| approved | 2 | 2 | PASS |
| canceled | 625 | 625 | PASS |
| created | 5 | 5 | PASS |
| delivered | 96,478 | 96,478 | PASS |
| invoiced | 314 | 314 | PASS |
| processing | 301 | 301 | PASS |
| shipped | 1,107 | 1,107 | PASS |
| unavailable | 609 | 609 | PASS |

Every status bucket matches exactly.

### 2b. Money totals (SUM over fact_orders)

The gold measures are stored as DOUBLE, so summing them over the
multi-item orders happens in a different order than in DuckDB. That
produces tiny floating-point noise in the raw sums. The largest raw
difference across the three totals in this run is **1.275e-05 absolute**
(**9.4e-13 relative**) on totals of ~13 million. This is
summation-order noise, **not** a data difference: after rounding to 2
decimals (cents, the real precision of the money) the totals are identical.
We therefore compare the rounded values.

| Measure | Legacy (raw) | Gold (raw) | Legacy (2dp) | Gold (2dp) | Match (2dp) |
| --- | ---: | ---: | ---: | ---: | --- |
| total_price | 13,591,643.700012 | 13,591,643.699999 | 13,591,643.70 | 13,591,643.70 | PASS |
| total_freight | 2,251,909.540000 | 2,251,909.540000 | 2,251,909.54 | 2,251,909.54 | PASS |
| total_payment | 16,008,872.119999 | 16,008,872.120000 | 16,008,872.12 | 16,008,872.12 | PASS |

All three money totals match to the cent. The raw columns differ only
in float noise beyond the 2nd decimal, as explained above.

## 3. Null rates for important columns

Null counts (and rate over the table's rows) for a few columns that are
allowed to be null by design. These should match between platforms.

| Column | Legacy nulls | Legacy rate | Gold nulls | Gold rate | Match |
| --- | ---: | ---: | ---: | ---: | --- |
| fact_orders.primary_seller_id | 775 | 0.7794% | 775 | 0.7794% | PASS |
| fact_orders.primary_product_id | 775 | 0.7794% | 775 | 0.7794% | PASS |
| dim_product.product_category_name_english | 623 | 1.8907% | 623 | 1.8907% | PASS |

Null counts match exactly. The null primary seller/product rows are
orders that have no line items (expected by the star-schema contract);
the null English category rows are products whose Portuguese category
has no translation (also expected).

## 4. Mismatched keys

Keys present on one platform but not the other (expected: 0 both ways).

| Key | In legacy not gold | In gold not legacy | Match |
| --- | ---: | ---: | --- |
| fact_orders.order_id | 0 | 0 | PASS |
| dim_customer.customer_id | 0 | 0 | PASS |
| dim_seller.seller_id | 0 | 0 | PASS |
| dim_product.product_id | 0 | 0 | PASS |
| dim_date.date_key | 0 | 0 | PASS |

No mismatched keys: every order_id and every dimension key exists on
both platforms.

## Overall result

| Comparison | Result |
| --- | --- |
| Row counts | PASS |
| Order counts by status | PASS |
| Money totals (rounded to 2dp) | PASS |
| Null rates | PASS |
| Mismatched keys | PASS |

**Overall: PASS.** The migrated medallion gold layer matches the legacy
mart on row counts, order-status counts, money totals (to the cent),
null rates and keys. The only difference anywhere is sub-cent float
noise in the raw DOUBLE money sums, which is explained in section 2b and
is not a data difference.

