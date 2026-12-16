# Databricks Medallion Migration

Migrate a legacy SQL star-schema mart (built on the public Olist Brazilian
e-commerce dataset) into a lakehouse using bronze, silver, and gold Delta tables,
and prove the migrated output matches the legacy output table-by-table.

## Important: where the pipeline runs

The medallion pipeline runs two ways, and both are real:

- **Local PySpark + delta-spark** — the development / CI path, driven by the
  `Makefile`. This is the default way to run it on your own machine.
- **Databricks Free Edition with Unity Catalog** — deployed and run for real on
  2026-12-16. The asset bundle (`databricks.yml`) was validated, deployed, and run
  with the Databricks CLI (v1.31.0); the `medallion_migration` job succeeded with
  all 6 tasks passing, building `medallion.bronze/silver/gold.*` Delta tables with
  three-part `catalog.schema.table` names, and the gold mart matched the legacy
  baseline exactly.

The code is written the Databricks way throughout (PySpark + Spark SQL, all Delta
tables, `catalog.schema.table` naming with separate bronze, silver, and gold
schemas), so the same `src/` logic runs in both places. See
`docs/platform_notes.md` for the Free Edition limits this was designed around, and
`docs/what_ran_where.md` for a line-by-line list of what ran locally versus what
ran on Databricks.

The legacy "platform" uses **DuckDB** (PostgreSQL in Docker was the first choice,
but Docker is not installed on this machine; DuckDB is the spec's allowed
fallback).

## Architecture

```mermaid
flowchart TD
    raw["Raw Olist CSVs<br/>(data/raw, 9 files)"]

    subgraph medallion["Medallion pipeline (PySpark + Delta: local or Databricks)"]
        bronze["bronze.*<br/>raw copy, enforced schema<br/>+ source file / load time"]
        silver["silver.*<br/>typed, standardized, deduped"]
        rejects["silver.rejects<br/>bad rows + reason"]
        gold["gold star schema<br/>fact_orders + dim_customer,<br/>dim_seller, dim_product, dim_date"]
    end

    legacy["Legacy DuckDB mart<br/>(sql/legacy, same star schema)"]
    quality["gold.quality_results<br/>data quality checks<br/>(32 local / 16 on Databricks)"]
    reconcile{"reconcile<br/>legacy vs gold:<br/>row counts + key totals"}
    report["docs/reconciliation_report.md"]
    runlog["gold.run_log<br/>per-step status + errors<br/>(local runner only)"]

    raw --> bronze --> silver --> gold
    silver --> rejects
    silver --> quality
    gold --> quality
    gold --> reconcile
    legacy --> reconcile
    reconcile --> report
    medallion -.->|every step logs, local run only| runlog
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
`docs/reconciliation_report.md`). On the real Databricks Free Edition run
(2026-12-16), the reconcile task (which runs on the job's serverless compute and
raises on any mismatch) passed, and the same figures were **also queried
independently on the SQL warehouse**: the **row counts (all 5 tables), the money
totals, and the order counts by status** all matched the legacy baseline. The
**0-mismatched-keys** result below is from the local reconciliation only — the
key-level check needs the legacy keys, which are not loaded on Databricks.

- **99,441 orders migrated** into `gold.fact_orders` (one row per order), the same
  count as the raw orders file and the legacy mart.
- **The migrated gold mart matches the legacy mart exactly.** All 5 tables have
  identical row counts (fact_orders 99,441; dim_customer 99,441; dim_seller 3,095;
  dim_product 32,951; dim_date 634), order counts by status match in every bucket,
  and (in the local reconciliation) there are **0 mismatched keys** in both
  directions on every table.
- **Money totals reconcile to the cent:** total item price **R$13,591,643.70**,
  total freight **R$2,251,909.54**, total payment **R$16,008,872.12**. (The raw
  DOUBLE sums differ only by sub-cent floating-point noise from summation order;
  rounded to cents they are identical. This is explained in the reconciliation
  report.)
- **32 of 32 data quality checks pass** locally (`scripts/run_quality.py`), and
  **15 of 15 pytest tests pass**. On the deployed Databricks job the quality
  notebook runs a 16-check subset (8 silver + 8 gold) and all 16 pass.
- **`silver.rejects` is empty (0 rows)**, because the raw Olist natural keys are
  all unique and non-null (verified by the silver validation step).

## Limitations

- **Only part of the UC governance SQL was applied.** The bundle was deployed and
  run for real on a Free Edition workspace (2026-12-16). From
  `sql/databricks/grants_comments_tags.sql`, what ran was: the `account users`
  catalog grant, all 5 COMMENTs (3 table + 2 column), and exactly 3 classification
  tags (`dim_customer.customer_unique_id=pii`, `dim_customer.customer_city=pii`,
  and the `fact_orders` table-level `data_domain=sales` / `layer=gold`). Two kinds
  of statements were NOT run: the group-scoped grants (`data-readers` /
  `data-engineers`), skipped because those groups don't exist on a single-user Free
  Edition workspace; and the 3 remaining tag statements
  (`dim_customer.customer_zip_code_prefix`, `dim_seller.seller_city`,
  `dim_seller.seller_zip_code_prefix`), kept as further examples. See
  `RESUME_CLAIMS.md` and `docs/what_ran_where.md`.
- **The daily schedule is deployed PAUSED.** The job defines a daily schedule but it
  was deployed paused on purpose, so deploying the bundle does not start recurring
  compute spend. Unpause it to actually run on a schedule.
- **Unity Catalog is emulated in the local run.** On Databricks the three-part
  `catalog.schema.table` names are real Unity Catalog objects. In the local run the
  same naming is emulated with databases (bronze/silver/gold) and Delta files under
  `data/lakehouse/`, not a UC metastore.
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
