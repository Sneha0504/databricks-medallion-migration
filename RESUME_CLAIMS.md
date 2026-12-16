# Resume claims — honest check

Each of the three resume bullets from `PROJECT.md`, tested one by one against what
was actually built and run, and marked TRUE, PARTLY TRUE, or FALSE. Where a claim
is PARTLY TRUE, it says exactly what to change to make it fully true.

---

## (a) "Migrated a legacy SQL star-schema mart on the public Olist e-commerce data to Databricks, building bronze, silver, and gold Delta tables with PySpark and Spark SQL and Unity Catalog naming."

**Verdict: TRUE.**

The bronze, silver, and gold Delta tables were really built with PySpark + Spark
SQL, and the gold layer reproduces the legacy star-schema mart exactly (same 5
tables, same grain, same row counts, same key totals — see the reconciliation
report). The code uses Unity-Catalog-style `catalog.schema.table` naming with
separate bronze, silver, and gold schemas (`src/config.py`, `src/delta_io.py`).

This now ran two ways, and both are true:

- **On a real Databricks Free Edition workspace with Unity Catalog** (run
  2026-12-16). The asset bundle was deployed and run with the Databricks CLI. The
  `medallion` catalog and the bronze/silver/gold schemas were created by hand with
  SQL `CREATE CATALOG` / `CREATE SCHEMA` statements on the serverless SQL warehouse
  before the job ran — needed because Free Edition "Default Storage" makes the plain
  catalog-create API require an explicit storage location. The notebooks' own
  `CREATE CATALOG/SCHEMA IF NOT EXISTS` statements then ran as no-ops because the
  objects already existed. The job built the bronze/silver/gold Delta tables using
  three-part `catalog.schema.table` names. Queried straight from the gold tables on
  the SQL warehouse, the gold mart matches the legacy baseline exactly.
- **On local Spark + delta-spark** (the development/CI path). Here the three-part
  namespace is emulated with databases bronze/silver/gold and Delta files under
  `data/lakehouse/`, and the locally-executed code uses two-part `schema.table`
  naming via `src/delta_io.py`. The full three-part Unity Catalog names live in
  `src/config.table_name()` and in the Databricks notebooks (`notebooks/*.py`).

**Done on 2026-12-16:** the notebooks / `databricks.yml` bundle were run on a real
Databricks Free Edition workspace with Unity Catalog, after creating a UC catalog +
volume and uploading the raw CSVs. See `docs/what_ran_where.md`.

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

**Verdict: TRUE.**

What is real:

- **Failure logging.** The local pipeline writes a `gold.run_log` table with one
  row per step per run (status + error message), and a failed run was demonstrated
  on purpose (the simulate-failure path in `src/pipeline.py`). On Databricks the
  deployed job gives per-task run history and status in the Jobs UI instead — the
  notebooks don't write `run_log` (that table is the local runner's).
- **GitHub Actions** (`.github/workflows/ci.yml`) runs ruff + pytest, a **PR
  template** exists (`.github/pull_request_template.md`), and a feature-branch / PR
  workflow is set up (`CONTRIBUTING.md`).
- The **runbook** (`docs/runbook.md`) and **data dictionary**
  (`docs/data_dictionary.md`) exist.
- The **Databricks job is defined as an asset bundle** (`databricks.yml`): 6
  serverless tasks chained in order (bronze, silver, quality_silver, gold,
  quality_gold, reconcile), with a daily schedule.
- **The bundle was deployed and run on a real Databricks Free Edition workspace**
  (2026-12-16). `databricks bundle validate` passed, `databricks bundle deploy -t dev`
  created the `medallion_migration` job, and `databricks bundle run` finished
  TERMINATED / SUCCESS with all 6 tasks succeeding in order (about 4 minutes on
  serverless compute). The daily schedule is defined and was deployed **PAUSED** on
  purpose, so deploying does not start recurring compute spend on the workspace.
  Deployment used the Databricks CLI (v1.31.0) authenticated via an OAuth profile.
- **Git pull requests.** A feature-branch / PR workflow is set up (`CONTRIBUTING.md`,
  the PR template, and GitHub Actions CI on PRs), and this Databricks deployment is
  itself delivered as a real pull request against `main`.

---

## Most important real numbers

Confirmed from the Delta tables and `docs/reconciliation_report.md` (local run). On
the real Databricks Free Edition run (2026-12-16), the reconcile task (which runs on
the job's serverless compute and raises on any mismatch) passed, and the same
figures were **also queried independently on the SQL warehouse** (not read off the
notebook's own output): the **row counts (all 5 tables), the money totals, and the
order counts by status** all matched the legacy baseline. The 0-mismatched-keys
result below is from the local reconciliation only — the key-level check needs the
legacy keys, which are not loaded on Databricks.

1. **99,441 orders migrated** into `gold.fact_orders`, and the gold mart **matches
   the legacy mart exactly**: identical row counts on all 5 tables (fact_orders
   99,441; dim_customer 99,441; dim_seller 3,095; dim_product 32,951; dim_date 634),
   and **0 mismatched keys** in both directions (local reconciliation).

2. **Money totals reconcile to the cent:** total item price **R$13,591,643.70**,
   total freight **R$2,251,909.54**, total payment **R$16,008,872.12**.

3. **Data quality passes.** The local pipeline runs 32 checks via
   `scripts/run_quality.py` (**32/32 pass**); the deployed Databricks quality
   notebook runs a 16-check subset (8 silver + 8 gold, **16/16 pass**). **15/15
   pytest tests pass**, and the **`silver.rejects` table is empty** because the raw
   Olist keys are all unique and non-null (verified, both locally and on Databricks).
