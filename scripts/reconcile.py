"""Migration reconciliation: compare the legacy (DuckDB) mart against the
medallion gold (local Delta) layer and write docs/reconciliation_report.md.

It compares the two platforms on:
  1. row counts per table (fact_orders + 4 dims),
  2. key totals (order counts by status; SUM price, freight, payment),
  3. null rates for a few important columns,
  4. mismatched keys (order_id and each dim PK) in one side but not the other.

Nothing is hard-coded: legacy numbers are read live from data/legacy/legacy.duckdb
(read-only) and gold numbers from the Delta tables. Every difference is explained
in the report in plain language.

A note on money: the gold measures are DOUBLE, so SUM over ~374 multi-item orders
differs from legacy by floating-point summation noise (up to ~1e-5 absolute,
~1e-12 relative). The exact max difference is computed at run time and reported.
After rounding to 2 decimals the totals match exactly, so we compare the rounded
values and explain the raw-vs-rounded difference honestly in the report.

Run with:  ./.venv/bin/python scripts/reconcile.py
(build both sides first with `make legacy bronze silver gold`)
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import duckdb

from pyspark.sql import functions as F

from src import config
from src.delta_io import read_delta
from src.spark_session import get_spark

LEGACY_DB = os.path.join(config.LEGACY_DIR, "legacy.duckdb")
REPORT_PATH = os.path.join(config.DOCS_DIR, "reconciliation_report.md")

TABLES = ["fact_orders", "dim_customer", "dim_seller", "dim_product", "dim_date"]

# dim PKs to check for mismatched keys (table -> key column)
DIM_KEYS = {
    "dim_customer": "customer_id",
    "dim_seller": "seller_id",
    "dim_product": "product_id",
    "dim_date": "date_key",
}


def mark(ok):
    return "PASS" if ok else "FAIL"


# --- gather numbers --------------------------------------------------------

def get_gold(spark):
    """Read everything we need from the gold Delta tables."""
    fact = read_delta(spark, config.GOLD_SCHEMA, "fact_orders")
    dim_product = read_delta(spark, config.GOLD_SCHEMA, "dim_product")

    g = {}
    g["counts"] = {t: read_delta(spark, config.GOLD_SCHEMA, t).count() for t in TABLES}

    totals = fact.select(
        F.sum("total_price").alias("total_price"),
        F.sum("total_freight").alias("total_freight"),
        F.sum("total_payment").alias("total_payment"),
    ).collect()[0]
    g["totals_raw"] = {k: float(totals[k]) for k in ["total_price", "total_freight", "total_payment"]}

    g["status"] = {
        r["order_status"]: r["count"]
        for r in fact.groupBy("order_status").count().collect()
    }

    g["null_primary_seller"] = fact.filter(F.col("primary_seller_id").isNull()).count()
    g["null_primary_product"] = fact.filter(F.col("primary_product_id").isNull()).count()
    g["null_product_english"] = dim_product.filter(
        F.col("product_category_name_english").isNull()
    ).count()

    # key sets (as python sets of strings) for the mismatch checks
    g["order_ids"] = {r[0] for r in fact.select("order_id").collect()}
    g["dim_keys"] = {}
    for t, col in DIM_KEYS.items():
        rows = read_delta(spark, config.GOLD_SCHEMA, t).select(col).collect()
        g["dim_keys"][t] = {str(r[0]) for r in rows}

    return g


def get_legacy(con):
    """Read everything we need from the legacy DuckDB mart."""
    leg = {}
    leg["counts"] = {
        t: con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in TABLES
    }

    row = con.execute(
        "SELECT SUM(total_price), SUM(total_freight), SUM(total_payment) FROM fact_orders"
    ).fetchone()
    leg["totals_raw"] = {
        "total_price": float(row[0]),
        "total_freight": float(row[1]),
        "total_payment": float(row[2]),
    }

    leg["status"] = {
        s: n
        for s, n in con.execute(
            "SELECT order_status, COUNT(*) FROM fact_orders GROUP BY order_status"
        ).fetchall()
    }

    leg["null_primary_seller"] = con.execute(
        "SELECT COUNT(*) FROM fact_orders WHERE primary_seller_id IS NULL"
    ).fetchone()[0]
    leg["null_primary_product"] = con.execute(
        "SELECT COUNT(*) FROM fact_orders WHERE primary_product_id IS NULL"
    ).fetchone()[0]
    leg["null_product_english"] = con.execute(
        "SELECT COUNT(*) FROM dim_product WHERE product_category_name_english IS NULL"
    ).fetchone()[0]

    leg["order_ids"] = {r[0] for r in con.execute("SELECT order_id FROM fact_orders").fetchall()}
    leg["dim_keys"] = {}
    for t, col in DIM_KEYS.items():
        rows = con.execute(f"SELECT {col} FROM {t}").fetchall()
        leg["dim_keys"][t] = {str(r[0]) for r in rows}

    return leg


# --- report building -------------------------------------------------------

def build_report(leg, g):
    """Build (markdown_text, overall_pass) from the gathered numbers."""
    lines = []
    checks_ok = []  # (label, ok)

    def w(s=""):
        lines.append(s)

    w("# Migration reconciliation report")
    w()
    w("Legacy (DuckDB) mart vs medallion gold (local Delta) layer. All numbers below")
    w("come from real runs: legacy from `data/legacy/legacy.duckdb` (read-only),")
    w("gold from the Delta tables under `data/lakehouse/gold`.")
    w()
    w("Each section shows a PASS/FAIL and the real numbers. Differences are")
    w("explained in plain language.")
    w()

    # 1. row counts
    w("## 1. Row counts per table")
    w()
    w("| Table | Legacy | Gold | Match |")
    w("| --- | ---: | ---: | --- |")
    counts_ok = True
    for t in TABLES:
        ok = leg["counts"][t] == g["counts"][t]
        counts_ok = counts_ok and ok
        w(f"| {t} | {leg['counts'][t]:,} | {g['counts'][t]:,} | {mark(ok)} |")
    w()
    checks_ok.append(("Row counts", counts_ok))
    if counts_ok:
        w("All five tables have identical row counts on both platforms.")
    else:
        w("Row counts differ - see the FAIL rows above.")
    w()

    # 2a. order counts by status
    w("## 2. Key totals")
    w()
    w("### 2a. Order counts by status")
    w()
    w("| Status | Legacy | Gold | Match |")
    w("| --- | ---: | ---: | --- |")
    all_statuses = sorted(set(leg["status"]) | set(g["status"]))
    status_ok = True
    for s in all_statuses:
        ln = leg["status"].get(s, 0)
        gn = g["status"].get(s, 0)
        ok = ln == gn
        status_ok = status_ok and ok
        w(f"| {s} | {ln:,} | {gn:,} | {mark(ok)} |")
    w()
    checks_ok.append(("Order counts by status", status_ok))
    if status_ok:
        w("Every status bucket matches exactly.")
    else:
        w("Some status counts differ - see the FAIL rows above.")
    w()

    # 2b. money totals (raw vs rounded)
    # Compute the real max raw difference across the three totals so the note
    # below reports actual numbers instead of a hard-coded guess.
    max_abs = 0.0
    max_rel = 0.0
    for k in ["total_price", "total_freight", "total_payment"]:
        abs_d = abs(leg["totals_raw"][k] - g["totals_raw"][k])
        rel_d = abs_d / abs(leg["totals_raw"][k]) if leg["totals_raw"][k] else 0.0
        max_abs = max(max_abs, abs_d)
        max_rel = max(max_rel, rel_d)

    w("### 2b. Money totals (SUM over fact_orders)")
    w()
    w("The gold measures are stored as DOUBLE, so summing them over the")
    w("multi-item orders happens in a different order than in DuckDB. That")
    w("produces tiny floating-point noise in the raw sums. The largest raw")
    w(f"difference across the three totals in this run is **{max_abs:.3e} absolute**")
    w(f"(**{max_rel:.1e} relative**) on totals of ~13 million. This is")
    w("summation-order noise, **not** a data difference: after rounding to 2")
    w("decimals (cents, the real precision of the money) the totals are identical.")
    w("We therefore compare the rounded values.")
    w()
    w("| Measure | Legacy (raw) | Gold (raw) | Legacy (2dp) | Gold (2dp) | Match (2dp) |")
    w("| --- | ---: | ---: | ---: | ---: | --- |")
    money_ok = True
    for k in ["total_price", "total_freight", "total_payment"]:
        lr = leg["totals_raw"][k]
        gr = g["totals_raw"][k]
        lrr = round(lr, 2)
        grr = round(gr, 2)
        ok = lrr == grr
        money_ok = money_ok and ok
        w(f"| {k} | {lr:,.6f} | {gr:,.6f} | {lrr:,.2f} | {grr:,.2f} | {mark(ok)} |")
    w()
    checks_ok.append(("Money totals (rounded to 2dp)", money_ok))
    if money_ok:
        w("All three money totals match to the cent. The raw columns differ only")
        w("in float noise beyond the 2nd decimal, as explained above.")
    else:
        w("A money total differs even after rounding - this would be a real data")
        w("difference and is flagged above.")
    w()

    # 3. null rates
    w("## 3. Null rates for important columns")
    w()
    w("Null counts (and rate over the table's rows) for a few columns that are")
    w("allowed to be null by design. These should match between platforms.")
    w()
    fact_rows = leg["counts"]["fact_orders"]
    prod_rows = leg["counts"]["dim_product"]
    null_specs = [
        ("fact_orders.primary_seller_id", "null_primary_seller", fact_rows),
        ("fact_orders.primary_product_id", "null_primary_product", fact_rows),
        ("dim_product.product_category_name_english", "null_product_english", prod_rows),
    ]
    w("| Column | Legacy nulls | Legacy rate | Gold nulls | Gold rate | Match |")
    w("| --- | ---: | ---: | ---: | ---: | --- |")
    nulls_ok = True
    for label, key, denom in null_specs:
        ln = leg[key]
        gn = g[key]
        ok = ln == gn
        nulls_ok = nulls_ok and ok
        lrate = ln / denom if denom else 0.0
        grate = gn / denom if denom else 0.0
        w(f"| {label} | {ln:,} | {lrate:.4%} | {gn:,} | {grate:.4%} | {mark(ok)} |")
    w()
    checks_ok.append(("Null rates", nulls_ok))
    if nulls_ok:
        w("Null counts match exactly. The null primary seller/product rows are")
        w("orders that have no line items (expected by the star-schema contract);")
        w("the null English category rows are products whose Portuguese category")
        w("has no translation (also expected).")
    else:
        w("A null count differs between platforms - see the FAIL rows above.")
    w()

    # 4. mismatched keys
    w("## 4. Mismatched keys")
    w()
    w("Keys present on one platform but not the other (expected: 0 both ways).")
    w()
    w("| Key | In legacy not gold | In gold not legacy | Match |")
    w("| --- | ---: | ---: | --- |")
    keys_ok = True

    # fact order_id
    only_leg = len(leg["order_ids"] - g["order_ids"])
    only_gold = len(g["order_ids"] - leg["order_ids"])
    ok = only_leg == 0 and only_gold == 0
    keys_ok = keys_ok and ok
    w(f"| fact_orders.order_id | {only_leg:,} | {only_gold:,} | {mark(ok)} |")

    # dim PKs
    for t, col in DIM_KEYS.items():
        only_leg = len(leg["dim_keys"][t] - g["dim_keys"][t])
        only_gold = len(g["dim_keys"][t] - leg["dim_keys"][t])
        ok = only_leg == 0 and only_gold == 0
        keys_ok = keys_ok and ok
        w(f"| {t}.{col} | {only_leg:,} | {only_gold:,} | {mark(ok)} |")
    w()
    checks_ok.append(("Mismatched keys", keys_ok))
    if keys_ok:
        w("No mismatched keys: every order_id and every dimension key exists on")
        w("both platforms.")
    else:
        w("Some keys exist on only one platform - see the FAIL rows above.")
    w()

    # overall
    overall = all(ok for _, ok in checks_ok)
    w("## Overall result")
    w()
    w("| Comparison | Result |")
    w("| --- | --- |")
    for label, ok in checks_ok:
        w(f"| {label} | {mark(ok)} |")
    w()
    if overall:
        w("**Overall: PASS.** The migrated medallion gold layer matches the legacy")
        w("mart on row counts, order-status counts, money totals (to the cent),")
        w("null rates and keys. The only difference anywhere is sub-cent float")
        w("noise in the raw DOUBLE money sums, which is explained in section 2b and")
        w("is not a data difference.")
    else:
        w("**Overall: FAIL.** One or more comparisons did not match - see the")
        w("sections above for the specific numbers.")
    w()

    return "\n".join(lines) + "\n", overall, checks_ok


def main():
    if not os.path.exists(LEGACY_DB):
        print(f"Legacy mart not found at: {LEGACY_DB}")
        print("Run `make legacy` first, then re-run reconcile.")
        sys.exit(1)

    spark = get_spark("reconcile")
    g = get_gold(spark)

    con = duckdb.connect(LEGACY_DB, read_only=True)
    try:
        leg = get_legacy(con)
    finally:
        con.close()

    spark.stop()

    report, overall, checks_ok = build_report(leg, g)

    os.makedirs(config.DOCS_DIR, exist_ok=True)
    with open(REPORT_PATH, "w") as f:
        f.write(report)

    print("--- Reconciliation summary ---")
    for label, ok in checks_ok:
        print(f"[{mark(ok)}] {label}")
    print(f"\nReport written to: {REPORT_PATH}")
    if overall:
        print("OVERALL: PASS")
    else:
        print("OVERALL: FAIL - see the report")
        sys.exit(1)


if __name__ == "__main__":
    main()
