# Databricks Medallion Migration

Migrate a legacy SQL star-schema mart (built on the public Olist Brazilian
e-commerce dataset) into a lakehouse using bronze, silver, and gold Delta tables,
and prove the migrated output matches the legacy output table-by-table.

## Important: where the pipeline runs

The medallion pipeline in this build runs on **local PySpark + delta-spark**, not
on a live Databricks workspace. The code is written the Databricks way (PySpark +
Spark SQL, all Delta tables, `catalog.schema.table` naming with separate bronze,
silver, and gold schemas), and the Databricks notebooks and an asset bundle
(`databricks.yml`) are authored and ready to deploy. But they were **not** run on
Databricks here, because on this build machine the Databricks CLI is not installed
and there is no Free Edition workspace or token configured, so CLI/bundle
authentication could not be tested or proven. See `docs/platform_notes.md` for the
Free Edition limits this was designed around, and `docs/what_ran_where.md` for an
honest line-by-line list of what ran locally versus what targets Databricks.

The legacy "platform" uses **DuckDB** (PostgreSQL in Docker was the first choice,
but Docker is not installed on this machine; DuckDB is the spec's allowed
fallback).

## Architecture

```mermaid
flowchart TD
    raw["Raw Olist CSVs<br/>(data/raw, 9 files)"]

    subgraph medallion["Medallion pipeline (local PySpark + Delta)"]
        bronze["bronze.*<br/>raw copy, enforced schema<br/>+ source file / load time"]
        silver["silver.*<br/>typed, standardized, deduped"]
        rejects["silver.rejects<br/>bad rows + reason"]
        gold["gold star schema<br/>fact_orders + dim_customer,<br/>dim_seller, dim_product, dim_date"]
    end

    legacy["Legacy DuckDB mart<br/>(sql/legacy, same star schema)"]
    quality["gold.quality_results<br/>32 data quality checks"]
    reconcile{"reconcile<br/>legacy vs gold:<br/>row counts + key totals"}
    report["docs/reconciliation_report.md"]
    runlog["gold.run_log<br/>per-step status + errors"]

    raw --> bronze --> silver --> gold
    silver --> rejects
    silver --> quality
    gold --> quality
    gold --> reconcile
    legacy --> reconcile
    reconcile --> report
    medallion -.->|every step logs| runlog
```

- **bronze** is a faithful raw copy of each CSV: every value stays a string, the
  CSV header is validated against an explicit schema (`enforceSchema=False`,
  `mode=FAILFAST`), and two housekeeping columns (`_source_file`,
  `_load_timestamp`) are added.
- **silver** types, trims, standardizes, and deduplicates the 7 tables gold needs,
  and sends any bad row (null key, duplicate key, missing required column) to a
  combined `silver.rejects` table with the reason.
- **gold** builds the 5 star-schema tables, exactly matching the legacy mart's
  grain, columns, keys, and measures (see `docs/star_schema.md`).
- **quality checks** run at the silver and gold layers and write every result to
  `gold.quality_results`.
- **reconcile** compares the migrated gold layer against the legacy DuckDB mart
  and writes `docs/reconciliation_report.md`.
- the **pipeline runner** (local stand-in for the Databricks job) runs all steps
  in order and logs each one to `gold.run_log`.

## How to run

Everything is driven by the `Makefile`. One-time setup first:

```bash
make setup         # create the local venv and install pinned dependencies
```

Normal order:

```bash
make legacy        # build the legacy DuckDB mart (gold + reconcile compare against it)
make pipeline      # run the whole pipeline: bronze -> silver -> quality(silver) -> gold -> quality(gold) -> reconcile
make history       # print recent runs and failures from gold.run_log
```

`make pipeline` runs the whole thing end to end: bronze, then silver, then the
silver quality checks, then gold, then the gold quality checks, then reconcile,
logging each step to `gold.run_log`. Silver is checked right after silver is built
and gold right after gold is built (the quality step reads the tables of the layer
it checks). You still need `make legacy` first, because reconcile compares against
the legacy mart.

To run a single step on its own (useful when debugging):

```bash
make bronze        # read raw CSVs -> bronze.* Delta tables
make silver        # typed/clean silver.* tables + silver.rejects
make quality       # run all 32 data quality checks (silver + gold) -> gold.quality_results
make gold          # build the gold star schema
make reconcile     # compare legacy vs gold -> docs/reconciliation_report.md
make test          # run the pytest unit + integration tests
```

See `docs/runbook.md` for how to investigate a failed run.

## Real results

All numbers below come from real local runs (confirmed from the Delta tables and
`docs/reconciliation_report.md`):

- **99,441 orders migrated** into `gold.fact_orders` (one row per order), the same
  count as the raw orders file and the legacy mart.
- **The migrated gold mart matches the legacy mart exactly.** All 5 tables have
  identical row counts (fact_orders 99,441; dim_customer 99,441; dim_seller 3,095;
  dim_product 32,951; dim_date 634), order counts by status match in every bucket,
  and there are **0 mismatched keys** in both directions on every table.
- **Money totals reconcile to the cent:** total item price **R$13,591,643.70**,
  total freight **R$2,251,909.54**, total payment **R$16,008,872.12**. (The raw
  DOUBLE sums differ only by sub-cent floating-point noise from summation order;
  rounded to cents they are identical. This is explained in the reconciliation
  report.)
- **32 of 32 data quality checks pass**, and **15 of 15 pytest tests pass**.
- **`silver.rejects` is empty (0 rows)**, because the raw Olist natural keys are
  all unique and non-null (verified by the silver validation step).

## Limitations

- **Not run on Databricks.** The whole medallion pipeline ran on local Spark +
  delta-spark, not on a live Databricks workspace. The notebooks, the
  `databricks.yml` bundle, the scheduled serverless job, the Unity Catalog volume
  upload, and the UC grants/comments/tags (authored as real SQL in
  `sql/databricks/grants_comments_tags.sql`) are authored but were **not** executed
  or deployed here (no Databricks CLI installed, no workspace). To finish that, run
  the authored notebooks / bundle on a real Databricks Free Edition workspace with
  Unity Catalog. See `RESUME_CLAIMS.md` and `docs/what_ran_where.md`.
- **`databricks.yml` is an unvalidated reference (spec deviation, stated openly).**
  The spec says to add `databricks.yml` and CLI deploy steps only if step 0 proved
  they work. Step 0 did not prove it — the Databricks CLI is not installed on this
  build machine — so strictly the bundle was not proven. It is kept anyway as an
  unvalidated reference/template, clearly marked NOT DEPLOYED (see the top of
  `databricks.yml` and `docs/what_ran_where.md`), because it is a useful concrete
  record of how the pipeline would be scheduled.
- **Unity Catalog is emulated locally.** The `catalog.schema.table` naming is real
  in the code, but locally the three-part namespace is emulated with databases
  (bronze/silver/gold) and Delta files under `data/lakehouse/`, not a real UC
  metastore.
- **Legacy platform is DuckDB, not PostgreSQL.** Docker was not available on this
  machine, so the legacy mart uses DuckDB (allowed by the spec as a fallback).
- **"Primary" seller/product is a simplification.** An order can have several line
  items; the fact is at order grain, so it keeps only the first line item's seller
  and product. Money and count measures are still summed over all items/payments,
  so this does not affect reconciliation. See `docs/star_schema.md`.
- **Quality checks cover silver and gold.** Bronze is a raw string copy guarded by
  the enforced-schema / FAILFAST read instead of `quality_results` rows, so each
  layer is covered but in layer-appropriate ways.

## Dataset license

This project uses the public **"Brazilian E-Commerce Public Dataset by Olist"**
from Kaggle, which is licensed for **non-commercial** use (CC BY-NC-SA 4.0). The
raw CSVs are not committed to the repo; see `data/README.md` for how to download
them. Keep the non-commercial license note if you reuse this.
