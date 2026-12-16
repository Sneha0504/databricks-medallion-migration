# Makefile for the Databricks Medallion Migration project.
# NOTE: the repo path contains a space ("Coding Projects"), so paths are quoted.

PYTHON = ./.venv/bin/python
PIP = ./.venv/bin/pip

.PHONY: setup profile smoke legacy bronze silver gold quality reconcile pipeline history test

# Create the local venv and install pinned dependencies.
setup:
	python3.12 -m venv .venv
	"$(PIP)" install --upgrade pip
	"$(PIP)" install -r requirements.txt
	"$(PIP)" check

# Profile the raw CSVs and (re)write docs/data_profile.md with real numbers.
profile:
	"$(PYTHON)" scripts/profile_data.py

# De-risking smoke test: write + read a Delta table locally.
smoke:
	"$(PYTHON)" scripts/smoke_delta.py

# Build the legacy (DuckDB) star-schema mart and print the real numbers.
legacy:
	"$(PYTHON)" scripts/build_legacy.py

# Medallion pipeline: bronze -> silver -> gold (all Delta tables).
bronze:
	"$(PYTHON)" scripts/run_bronze.py

silver:
	"$(PYTHON)" scripts/run_silver.py

gold:
	"$(PYTHON)" scripts/run_gold.py

# Data quality checks across silver + gold -> gold.quality_results.
quality:
	"$(PYTHON)" scripts/run_quality.py

# Reconcile legacy (DuckDB) vs gold (Delta) -> docs/reconciliation_report.md.
reconcile:
	"$(PYTHON)" scripts/reconcile.py

# Run the whole pipeline in order (bronze -> silver -> quality -> gold ->
# reconcile) and log every step to gold.run_log.
pipeline:
	"$(PYTHON)" scripts/run_pipeline.py

# Print the pipeline run history from gold.run_log.
history:
	"$(PYTHON)" scripts/show_run_history.py

# Run the pytest unit + integration test suite.
test:
	"$(PYTHON)" -m pytest -q
