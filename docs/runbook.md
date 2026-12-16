# Runbook

How to run the medallion pipeline and how to investigate a failed run. Plain
steps, no marketing.

## What the pipeline does

The pipeline runs six steps in this order:

1. **bronze** - read the raw Olist CSVs, write `bronze.*` Delta tables.
2. **silver** - type / standardize / deduplicate, write `silver.*` + `silver.rejects`.
3. **quality_silver** - run the silver data quality checks (~18), overwrite
   `gold.quality_results`.
4. **gold** - build the star schema (`gold.fact_orders` + 4 dims).
5. **quality_gold** - run the gold data quality checks (~14), append to
   `gold.quality_results` (so the table then holds all 32).
6. **reconcile** - compare gold against the legacy DuckDB mart, write
   `docs/reconciliation_report.md`.

Quality is split so silver is checked right after silver is built and gold right
after gold is built. The quality step reads the tables of the layer it checks, so
it cannot run before that layer exists (this is why gold is not checked before it
is built). Run `make quality` on its own to run all 32 at once (`--layer all`).

Locally this is driven by `scripts/run_pipeline.py` (`make pipeline`). On
Databricks it is the `medallion_migration` job in `databricks.yml`, which was
deployed and ran successfully on a Free Edition workspace on 2026-12-16 (see
`docs/platform_notes.md`).

Locally, every step writes one row to the **run_log** table (`gold.run_log`):
`run_id`, `step_name`, `status`, `start_time`, `end_time`, `duration_s`,
`error_message`. Rows are appended, so history accumulates across runs. If a step
fails, it is logged as `failed` with the error message and the run stops there
(later steps do not run). `run_log` is written by the local pipeline runner only;
on Databricks the per-task run history and status are in the Jobs UI instead.

## How to run it

```bash
make legacy        # build the legacy DuckDB mart (needed by gold + reconcile)
make pipeline      # bronze -> silver -> quality(silver) -> gold -> quality(gold) -> reconcile
make history       # print recent runs and failures from gold.run_log
```

To run a single step on its own:

```bash
make bronze        # or: make silver / make quality / make gold / make reconcile
```

## Investigating a failed run

1. **Look at run_log.** Run `make history` (or
   `./.venv/bin/python scripts/show_run_history.py`). Find the most recent
   `run_id` and the step whose `status` is `failed`. The `error_message` column
   holds the tail of that step's output, usually with the actual exception on the
   last line.

   On Databricks there is no `run_log` for the job; look at the run history and
   per-task status in the Jobs UI for the `medallion_migration` job instead.
   (`notebooks/run_history.py` is a local helper that reads the local runner's
   `run_log`; it is not part of the deployed job.)

2. **Re-run just that step** to see the full output:

   ```bash
   make <step>     # e.g. make silver
   ```

   The full traceback prints to the console (run_log only keeps the tail).

3. **Fix the cause, then re-run the pipeline** with `make pipeline`. A fresh
   `run_id` is written, so you can confirm the step now shows `success`.

## Common issues

- **Missing raw CSVs.** If `data/raw/` does not contain the 9 Olist CSVs, bronze
  fails with a `FileNotFoundError` (this is also what
  `./.venv/bin/python scripts/run_pipeline.py --simulate-failure` triggers on
  purpose, to demonstrate failure logging; the flag can't be passed through
  `make`). Fix: download the Olist dataset into `data/raw/` (see `data/README.md`).

- **Legacy DB not built.** `gold` and `reconcile` read the legacy mart at
  `data/legacy/legacy.duckdb`. If it is missing they print
  "Legacy mart not found" and exit non-zero. Fix: run `make legacy` first.

- **A quality check fails.** `gold.quality_results` has one row per check with a
  `passed` flag and an `observed` failing count. A failing row is a real data
  issue (e.g. an orphan key), not a crash - read the `details` column to see what
  was checked, then look at the offending table.

- **Reconcile shows FAIL.** Open `docs/reconciliation_report.md`. Each section
  shows the real legacy vs gold numbers and explains the difference. A row-count
  or key mismatch points at the layer that changed.

- **Stale metastore / table-not-found locally.** The local Spark metastore is not
  persisted between separate processes; the project always reads tables by their
  Delta path (`data/lakehouse/<schema>/<table>`) via `src/delta_io.py`, so this is
  not usually a problem. If something looks stale, do a full rebuild (below).

## Full rebuild

Rebuild everything from scratch (legacy + all layers + checks + reconcile):

```bash
make legacy
make pipeline
make history
```

If you want to wipe the local outputs first, delete `data/lakehouse/` and
`data/legacy/` (both are git-ignored) and then run the commands above.
