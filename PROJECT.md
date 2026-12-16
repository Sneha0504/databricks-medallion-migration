# Databricks Medallion Migration

Repo name: `databricks-medallion-migration`

You are building a portfolio project end to end. Do not stop to ask questions
unless the dataset is missing. Everything reported anywhere must come from real
runs. Never hard-code results, and never claim a feature that was not actually run.

## GOAL
Migrate a legacy SQL star-schema mart, built on the public Olist Brazilian
e-commerce dataset, into a Databricks lakehouse using bronze, silver, and gold
Delta tables, and prove the migrated output matches the legacy output.

## INPUT
The Olist CSV files (Kaggle: "Brazilian E-Commerce Public Dataset by Olist",
non-commercial license) will be in `./data/raw`. If they are missing, stop and
list exactly which files to download.

## STEP 0 — PLATFORM CHECK
Read the current Databricks Free Edition docs and write what is and is not
available into `docs/platform_notes.md`. Expect and respect: serverless compute
only, one small SQL warehouse, a limit on concurrent job tasks, one active
Lakeflow pipeline per type, no custom storage locations, limited outbound
internet (so data must be uploaded into a Unity Catalog volume), and restricted
DBFS root access. Test whether the Databricks CLI and bundles can authenticate to
Free Edition. If they cannot, document that and deploy another way. Do not claim
CLI or bundle deployment unless it worked.

## BUILD
1. Legacy baseline: SQL scripts on PostgreSQL in Docker (DuckDB as a fallback)
   that build a fulfillment star schema: fact_orders plus customer, seller,
   product, and date dimensions. This is the "legacy platform."
2. Databricks medallion pipeline in PySpark and Spark SQL, all Delta tables.
   Bronze: raw copy with source file and load-time columns and an enforced
   schema. Silver: typed, deduplicated, standardized, with a rejects table that
   records the reason for each rejected row. Gold: the same star schema as the
   legacy mart. Use catalog.schema.table naming with separate bronze, silver, and
   gold schemas, and document grants, comments, and classification tags where
   Unity Catalog supports them. Put transformation logic in plain Python functions
   under src/ so it can be tested locally.
3. Tests and quality: pytest unit tests for each transform on small fixtures
   (local PySpark with delta-spark so CI can run them). Data quality checks at each
   layer (nulls, uniqueness, referential integrity, value ranges, accepted values)
   that write results to a quality_results table. One end-to-end integration test
   from bronze to gold on a small sample.
4. Migration validation: a script and `docs/reconciliation_report.md` comparing
   legacy vs Databricks gold on row counts per table, key totals (order counts by
   status, sums of price, freight, and payment value), null rates, and mismatched
   keys. Explain every difference honestly.
5. Operations: a scheduled Databricks job (bronze, silver, quality checks, gold,
   reconcile) on serverless compute, with a run_log table for failures and a
   notebook that shows run history. Write a short runbook for how to investigate a
   failed run.
6. Git practices: GitHub repo, feature branches and pull requests with clear
   descriptions, a PR template, and GitHub Actions running ruff and pytest. Add
   databricks.yml and CLI deploy steps only if step 0 proved they work.
7. Docs: README (goal, architecture diagram in mermaid, how to run, real results,
   limitations), data dictionary, runbook, `docs/what_ran_where.md` (what ran on
   Databricks vs locally), and `RESUME_CLAIMS.md`.

## RESUME_CLAIMS.md
Must test these three resume bullets one by one and mark each TRUE, PARTLY TRUE
(say what to change), or FALSE:
- (a) "Migrated a legacy SQL star-schema mart on the public Olist e-commerce data
  to Databricks, building bronze, silver, and gold Delta tables with PySpark and
  Spark SQL and Unity Catalog naming."
- (b) "Wrote unit and integration tests and data quality checks at each layer,
  then reconciled the migrated tables against the legacy output on row counts and
  key totals to check they matched."
- (c) "Scheduled the pipeline as a Databricks job with failure logging, and set up
  Git pull requests, GitHub Actions tests, and deployment with the Databricks CLI,
  plus a runbook and data dictionary documenting the logic."

Also list the two or three most important real numbers from the runs, in plain
language.

## RULES
No secrets in the repo (provide `.env.example`). Keep the dataset license note.
Write the README in plain, human language with no marketing tone. If any step
fails, record the failure and what you did instead.

## CODE STYLE
Write the code as if a student or fresher wrote it: straightforward, not overly
complex, easy to understand, but still well-structured.
