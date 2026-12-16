"""Run the whole medallion pipeline locally, in order, with run_log logging.

Order: bronze -> silver -> quality(silver) -> gold -> quality(gold) -> reconcile
(the same order as the scheduled Databricks job in databricks.yml). Each step is
one of the existing
scripts/run_*.py scripts run as its own process; every step writes one row to the
gold.run_log Delta table. If a step fails the run stops and the failure is logged.

Usage:
  ./.venv/bin/python scripts/run_pipeline.py                 # normal full run
  ./.venv/bin/python scripts/run_pipeline.py --simulate-failure  # demo a failure

(or just `make pipeline`)
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.pipeline import run_pipeline


def main():
    simulate_failure = "--simulate-failure" in sys.argv

    ok = run_pipeline(simulate_failure=simulate_failure)

    if ok:
        print("\nPIPELINE DONE - all steps succeeded.")
    else:
        print("\nPIPELINE FAILED - see the failed step in gold.run_log above.")
        sys.exit(1)


if __name__ == "__main__":
    main()
