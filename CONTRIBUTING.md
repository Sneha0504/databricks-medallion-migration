# Contributing

This project uses a simple feature-branch + pull-request workflow. `main` always
stays green (ruff + pytest passing), so changes go in through PRs, not direct
pushes to `main`.

## Setup

```bash
make setup            # create .venv and install pinned deps from requirements.txt
```

You also need Java 17 on your PATH (PySpark/delta-spark need a JVM).

## Workflow

1. Create a feature branch off `main`:

   ```bash
   git checkout main
   git pull
   git checkout -b feature/short-description
   ```

2. Make your change. Keep the code simple and readable, matching the existing
   style.

3. Run the checks locally before pushing:

   ```bash
   ruff check .          # lint
   make test             # pytest (unit + integration)
   ```

   If you changed pipeline logic, also run it end to end:

   ```bash
   make pipeline         # bronze -> silver -> quality(silver) -> gold -> quality(gold) -> reconcile
   make history          # show gold.run_log so you can confirm the run
   ```

4. Commit and push the branch:

   ```bash
   git add -A
   git commit -m "Short, clear message"
   git push -u origin feature/short-description
   ```

5. Open a pull request. The PR template will prompt you for what changed, why,
   and how you tested it. Fill in the checklist.

6. GitHub Actions (`.github/workflows/ci.yml`) runs `ruff check .` and `pytest -q`
   on the PR. Both must pass before merging.

7. After review, merge the PR and delete the branch.

## Notes

- Never commit secrets. `.env` is git-ignored; only `.env.example` is tracked.
- The Databricks bundle (`databricks.yml`) and the notebooks under `notebooks/`
  were deployed and run on a Databricks Free Edition workspace on 2026-12-16 (see
  `docs/what_ran_where.md`). If you change them, don't claim a new Databricks run in
  a PR unless you actually re-ran it.
