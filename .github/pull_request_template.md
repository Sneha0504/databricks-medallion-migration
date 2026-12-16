# Pull request

## What changed
<!-- A short, plain description of what this PR does. -->

## Why
<!-- The reason for the change / what problem it solves. -->

## How it was tested
<!-- What you ran locally and the real result. For example:
     - `make test` (pytest)
     - `ruff check .`
     - `make pipeline` and checked gold.run_log with `make history`
     - `make reconcile` and checked docs/reconciliation_report.md -->

## Checklist
- [ ] `ruff check .` passes
- [ ] `pytest -q` passes (all unit + integration tests)
- [ ] If the pipeline logic changed, I re-ran `make pipeline` and it succeeded
- [ ] If gold/legacy changed, I re-ran `make reconcile` and the report still shows PASS
- [ ] No secrets committed (`.env` stays local; `.env.example` only)
- [ ] Docs updated if behavior changed (README / runbook / data dictionary)
