# Resume claims — honest check

Each of the three resume bullets from `PROJECT.md`, tested one by one against what
was actually built and run, and marked TRUE, PARTLY TRUE, or FALSE. Where a claim
is PARTLY TRUE, it says exactly what to change to make it fully true.

---

## (a) "Migrated a legacy SQL star-schema mart on the public Olist e-commerce data to Databricks, building bronze, silver, and gold Delta tables with PySpark and Spark SQL and Unity Catalog naming."

**Verdict: PARTLY TRUE.**

The bronze, silver, and gold Delta tables were really built with PySpark + Spark
SQL, and the gold layer reproduces the legacy star-schema mart exactly (same 5
tables, same grain, same row counts, same key totals — see the reconciliation
report). The code uses Unity-Catalog-style `catalog.schema.table` naming with
separate bronze, silver, and gold schemas (`src/config.py`, `src/delta_io.py`).

The part that is not fully true: it was run on **local Spark + delta-spark, not on
a live Databricks workspace**, and the three-part Unity Catalog namespace is
**emulated locally** (databases bronze/silver/gold with Delta files under
`data/lakehouse/`) rather than created in a real Unity Catalog metastore. Concretely,
the locally-executed code uses **two-part `schema.table` naming** (the DataFrame API
plus `CREATE DATABASE`/`CREATE TABLE` in Spark SQL via `src/delta_io.py`), while the
full **three-part `catalog.schema.table` Unity Catalog names** appear in
`src/config.table_name()` and in the authored Databricks notebooks (`notebooks/*.py`),
which target a real workspace.

**To make fully TRUE:** run the authored notebooks / `databricks.yml` bundle on a
real Databricks Free Edition workspace with Unity Catalog, after uploading the raw
data to a UC volume first.

---

## (b) "Wrote unit and integration tests and data quality checks at each layer, then reconciled the migrated tables against the legacy output on row counts and key totals to check they matched."

**Verdict: TRUE.**

- **15 pytest unit + integration tests pass** (`make test`): per-transform unit
  tests on small fixtures plus one end-to-end bronze-to-gold integration test.
- **Data quality checks run and write to `gold.quality_results`:** 32 checks total,
  **32/32 pass** (nulls, uniqueness, referential integrity, value ranges, accepted
  values).
- **Reconciliation matches:** `scripts/reconcile.py` compares the migrated gold
  layer against the legacy DuckDB mart on row counts and key totals; everything
  matches, with one tiny, explained note — the raw DOUBLE money sums differ by
  sub-cent floating-point noise from summation order, and after rounding to cents
  the totals are identical. Overall result: PASS.

One nuance to state plainly: the `quality_results` checks are at the **silver and
gold** layers; **bronze** is a raw string copy that is instead guarded by an
enforced-schema / FAILFAST read. So "each layer" is covered, but in
layer-appropriate ways rather than identical check rows at every layer.

---

## (c) "Scheduled the pipeline as a Databricks job with failure logging, and set up Git pull requests, GitHub Actions tests, and deployment with the Databricks CLI, plus a runbook and data dictionary documenting the logic."

**Verdict: PARTLY TRUE.**

What is real:

- **Failure logging** is real and runs locally: a `gold.run_log` table records one
  row per step per run with status and error message, and a failed run was
  demonstrated on purpose (the simulate-failure path in `src/pipeline.py`).
- **GitHub Actions** (`.github/workflows/ci.yml`) runs ruff + pytest, a **PR
  template** exists (`.github/pull_request_template.md`), and a feature-branch / PR
  workflow is set up (`CONTRIBUTING.md`).
- The **runbook** (`docs/runbook.md`) and **data dictionary**
  (`docs/data_dictionary.md`) exist.
- The **Databricks job is defined as an asset bundle** (`databricks.yml`): 6
  serverless tasks chained in order (bronze, silver, quality_silver, gold,
  quality_gold, reconcile), with a daily schedule. Note the spec said to include
  `databricks.yml` only if step 0 proved the CLI works; it did not (CLI not
  installed), so the bundle is kept as an unvalidated reference/template, clearly
  marked NOT DEPLOYED — see `README.md` and `docs/what_ran_where.md`.

What is not true yet:

- The Databricks job was **not scheduled or deployed** on Databricks.
- **Deployment via the Databricks CLI was not done** — the CLI is not installed on
  this machine and there is no workspace in this build.
- Real pull requests have not been opened on GitHub yet (the workflow and template
  are set up, but the PRs themselves are pending).

**To make fully TRUE:** install and authenticate the Databricks CLI against a Free
Edition workspace, `databricks bundle deploy` the job (so it is actually scheduled),
and open real pull requests on GitHub.

---

## Most important real numbers

Confirmed from the Delta tables and `docs/reconciliation_report.md`:

1. **99,441 orders migrated** into `gold.fact_orders`, and the Databricks-style
   gold mart **matches the legacy mart exactly**: identical row counts on all 5
   tables (fact_orders 99,441; dim_customer 99,441; dim_seller 3,095; dim_product
   32,951; dim_date 634) and **0 mismatched keys** in both directions.

2. **Money totals reconcile to the cent:** total item price **R$13,591,643.70**,
   total freight **R$2,251,909.54**, total payment **R$16,008,872.12**.

3. **32/32 data quality checks pass**, **15/15 tests pass**, and the
   **`silver.rejects` table is empty** because the raw Olist keys are all unique
   and non-null (verified).
