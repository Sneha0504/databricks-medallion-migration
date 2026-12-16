# What ran where

An honest split of what was actually executed in this build versus what is written
but not run. The short version: **everything in the pipeline ran for real on local
PySpark + delta-spark**; **everything that needs a live Databricks workspace is
authored but was not executed**, because the Databricks CLI is not installed on
this machine and there is no Free Edition workspace or token configured (see
`docs/platform_notes.md`).

| Ran LOCALLY (for real) | Targets DATABRICKS (authored, NOT executed here) |
| --- | --- |
| Legacy DuckDB mart: `make legacy` builds the 5 star-schema tables in `data/legacy/legacy.duckdb` from `sql/legacy/*.sql`. | — (the legacy platform is intentionally local.) |
| Bronze / silver / gold as PySpark + Delta tables under `data/lakehouse/`, run by `scripts/run_*.py` via `src/`. | The 5 notebooks in `notebooks/` (`bronze.py`, `silver.py`, `quality.py`, `gold.py`, `reconcile.py`) that wrap the same `src/` logic for Databricks. Authored, not run. |
| 32 data quality checks -> `gold.quality_results` (`make quality`). 32/32 pass. Run per-layer in the pipeline: `--layer silver` (~18, overwrite) then `--layer gold` (~14, append). | Same checks, via `notebooks/quality.py` (a `layer` widget selects silver/gold/all). Not run on Databricks. |
| Reconciliation legacy vs gold -> `docs/reconciliation_report.md` (`make reconcile`). Overall PASS. | Same, via `notebooks/reconcile.py`. Not run on Databricks. |
| 15 pytest unit + integration tests (`make test`) on local Spark. 15/15 pass. | — (tests are a local / CI concern.) |
| Pipeline job runner + `gold.run_log`: `make pipeline` runs all 6 steps in order (bronze -> silver -> quality_silver -> gold -> quality_gold -> reconcile) and logs each; a failed run was demonstrated with the simulate-failure path. | The `medallion_migration` job in `databricks.yml`: 6 serverless tasks chained with `depends_on` (quality split into quality_silver + quality_gold), a daily schedule. Authored, **not scheduled or deployed**. |
| GitHub Actions CI (`.github/workflows/ci.yml`): ruff + pytest. Runs on GitHub's runners, not Databricks. | — |
| — | Unity Catalog volume upload of the raw CSVs (`/Volumes/medallion/raw/olist`). Documented, not performed (no workspace). |
| — | Unity Catalog grants, comments, and classification tags. **Authored as real SQL in `sql/databricks/grants_comments_tags.sql`** (GRANTs, COMMENTs, classification tags), referenced from `notebooks/gold.py`. Clearly marked NOT executed here (no workspace/CLI). |
| — | Databricks CLI / asset-bundle deploy (`databricks bundle validate` / `deploy` / `run`). CLI not installed here, so not tested or proven. |

**Note on `databricks.yml` (spec deviation, stated openly):** the spec says to add
`databricks.yml` and CLI deploy steps only if step 0 proved they work. Step 0 did
not prove it (the Databricks CLI is not installed on this build machine), so
strictly the bundle was not proven. It is kept anyway as an unvalidated
reference/template, clearly marked NOT DEPLOYED at the top of the file, because it
is a useful concrete record of how the pipeline would be scheduled.

## Why Databricks parts were not executed

From `docs/platform_notes.md`: on this build machine `which databricks` returns
nothing (CLI not installed) and there is no Free Edition workspace/token
configured. The official Free Edition docs do not say whether the CLI/bundles
authenticate to Free Edition, so rather than claim it works, this project marks it
as not executed. The code is written so someone with a Free Edition account could
run it as-is.

## How to finish the Databricks side

1. Install and authenticate the Databricks CLI against a Free Edition workspace
   (`databricks auth login`).
2. Upload the raw Olist CSVs into a Unity Catalog volume
   (`/Volumes/medallion/raw/olist`) — Free Edition has restricted outbound
   internet, so data must be uploaded, not pulled at run time.
3. `databricks bundle validate`, then `databricks bundle deploy -t dev`, then
   `databricks bundle run medallion_migration -t dev`.
4. Apply the UC grants/tags and confirm the scheduled job runs.
