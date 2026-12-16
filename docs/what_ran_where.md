# What ran where

An honest split of what was actually executed. The short version: **everything in
the pipeline ran for real on local PySpark + delta-spark** (the development / CI
path), **and** the whole thing was then **deployed and run for real on a Databricks
Free Edition workspace on 2026-12-16**. Both are true. The table below says which
piece ran where.

| Ran LOCALLY (for real) | Ran on DATABRICKS Free Edition (2026-12-16, for real) |
| --- | --- |
| Legacy DuckDB mart: `make legacy` builds the 5 star-schema tables in `data/legacy/legacy.duckdb` from `sql/legacy/*.sql`. | The legacy platform stays local. Its baseline numbers were exported (`scripts/export_legacy_baseline.py`) and loaded into `medallion.gold.legacy_baseline` (metric/value, 16 rows) so the reconcile notebook can compare against them. |
| Bronze / silver / gold as PySpark + Delta tables under `data/lakehouse/`, run by `scripts/run_*.py` via `src/`. | The 5 notebooks in `notebooks/` (`bronze.py`, `silver.py`, `quality.py`, `gold.py`, `reconcile.py`) wrap the same `src/` logic. Deployed via the asset bundle and run as the `medallion_migration` job — all tasks succeeded, building `medallion.bronze/silver/gold.*` Delta tables with three-part UC names. |
| 32 data quality checks -> `gold.quality_results` (`make quality`). 32/32 pass. Run per-layer in the pipeline: `--layer silver` (~18, overwrite) then `--layer gold` (~14, append). | `notebooks/quality.py` runs a 16-check subset (8 silver + 8 gold) as the `quality_silver` + `quality_gold` tasks. 8/8 and 8/8 passed. |
| Reconciliation legacy vs gold -> `docs/reconciliation_report.md` (`make reconcile`). Overall PASS. | `notebooks/reconcile.py` compared gold to `medallion.gold.legacy_baseline` on row counts, money totals, and status counts — passed. |
| 15 pytest unit + integration tests (`make test`) on local Spark. 15/15 pass. | — (tests are a local / CI concern.) |
| Pipeline job runner + `gold.run_log`: `make pipeline` runs all 6 steps in order (bronze -> silver -> quality_silver -> gold -> quality_gold -> reconcile) and logs each; a failed run was demonstrated with the simulate-failure path. | The `medallion_migration` job in `databricks.yml`: 6 serverless tasks chained with `depends_on` (quality split into quality_silver + quality_gold). Deployed and run (TERMINATED / SUCCESS, ~4 min). The daily schedule is defined and was deployed PAUSED. Per-task status is in the Jobs UI (the job does not write `run_log`). |
| GitHub Actions CI (`.github/workflows/ci.yml`): ruff + pytest. Runs on GitHub's runners, not Databricks. | — |
| — | Unity Catalog provisioning: catalog `medallion` + schemas raw/bronze/silver/gold + managed volume `medallion.raw.olist`, then all 9 raw Olist CSVs uploaded to the volume with `databricks fs cp`. |
| — | Unity Catalog grants, comments, and tags from `sql/databricks/grants_comments_tags.sql`: the `account users` catalog grant, 5 COMMENTs, and 3 TAGS (`dim_customer.customer_unique_id` = pii, `dim_customer.customer_city` = pii, and `fact_orders` table = data_domain/layer) were applied (verified in `information_schema`). NOT run: the group-scoped grants (`data-readers` / `data-engineers`, no such groups on a single-user Free Edition workspace) and the other 3 tag statements (`customer_zip_code_prefix`, `seller_city`, `seller_zip_code_prefix`). |
| — | Databricks CLI / asset-bundle deploy: `databricks bundle validate` (OK), `deploy -t dev` (created the job), `run` (SUCCESS). CLI v1.31.0, OAuth profile. |

## The real Databricks run (2026-12-16)

- **Tooling:** Databricks CLI v1.31.0 (Homebrew), authenticated to a Free Edition
  workspace via an OAuth CLI profile.
- **Provisioning:** created the `medallion` catalog, the raw/bronze/silver/gold
  schemas, and the managed volume `medallion.raw.olist`; uploaded the 9 raw CSVs.
  On Free Edition "Default Storage" the catalog had to be created with SQL
  `CREATE CATALOG` through the SQL warehouse, because `databricks catalogs create`
  wants an explicit storage location (see `docs/platform_notes.md`).
- **Deploy + run:** `databricks bundle validate` = OK, `deploy -t dev` created the
  `medallion_migration` job, `bundle run` finished TERMINATED / SUCCESS. All 6 tasks
  succeeded in order in about 4 minutes on serverless compute.
- **Results, queried independently on the SQL warehouse** (not read off the notebook
  output): row counts fact_orders 99,441; dim_customer 99,441; dim_seller 3,095;
  dim_product 32,951; dim_date 634 — exactly matching the legacy baseline. Money
  totals total_price R$13,591,643.70; total_freight R$2,251,909.54; total_payment
  R$16,008,872.12 — all matching. Order-status counts also matched for all 8
  statuses. Quality: silver 8/8 and gold 8/8 passed; `silver.rejects` had 0 rows.
  The reconcile task (which runs on the job's serverless compute, and raises on any
  mismatch) also passed.
- **Governance:** applied and verified in `information_schema` — the `account users`
  catalog grant, the 5 COMMENTs, and 3 TAGS (`dim_customer.customer_unique_id` = pii,
  `dim_customer.customer_city` = pii, `fact_orders` table = data_domain/layer). NOT
  run: the group-scoped grants (no such groups on a single-user workspace) and the
  other 3 tag statements (`customer_zip_code_prefix`, `seller_city`,
  `seller_zip_code_prefix`).
- **Schedule:** defined daily, deployed PAUSED on purpose so deploying doesn't start
  recurring compute spend.

## How to reproduce the Databricks side

1. Install and authenticate the Databricks CLI against a Free Edition workspace
   (`databricks auth login`).
2. Create the `medallion` catalog (via SQL `CREATE CATALOG` on the SQL warehouse if
   on Default Storage), the schemas, and the `medallion.raw.olist` volume; upload
   the raw Olist CSVs into the volume — Free Edition has restricted outbound
   internet, so data must be uploaded, not pulled at run time.
3. Load the legacy baseline into `medallion.gold.legacy_baseline` (export it with
   `scripts/export_legacy_baseline.py`).
4. `databricks bundle validate`, then `databricks bundle deploy -t dev`, then
   `databricks bundle run medallion_migration -t dev`.
5. Apply the UC grants/comments/tags from `sql/databricks/grants_comments_tags.sql`
   (the group-scoped grants need the `data-readers` / `data-engineers` groups to
   exist first, so on a single-user Free Edition workspace they are skipped).
