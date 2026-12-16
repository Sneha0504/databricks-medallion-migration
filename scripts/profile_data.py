"""Profile the raw Olist CSVs.

Reads each of the 9 raw CSVs with Spark (this also smoke-tests CSV reads),
prints row count + columns for each, and writes docs/data_profile.md with the
real numbers.

Run with:  ./.venv/bin/python scripts/profile_data.py
"""

import os
import sys

# Make "src" importable when running this file directly.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src import config
from src.spark_session import get_spark


def profile_file(spark, name, path):
    # multiLine + escape handle quoted fields that contain newlines/quotes
    # (olist_order_reviews has review comments with embedded line breaks;
    # without multiLine Spark splits them into extra rows).
    df = spark.read.csv(
        path, header=True, inferSchema=False, multiLine=True, escape='"'
    )
    return {
        "name": name,
        "file": os.path.basename(path),
        "rows": df.count(),
        "columns": df.columns,
    }


def main():
    spark = get_spark("profile_data")

    results = []
    for name in config.RAW_FILES:
        path = config.raw_path(name)
        if not os.path.exists(path):
            print(f"MISSING: {path}")
            continue
        info = profile_file(spark, name, path)
        results.append(info)
        print(f"{info['file']}: {info['rows']} rows, {len(info['columns'])} columns")
        print(f"  columns: {', '.join(info['columns'])}")

    write_report(results)
    spark.stop()


def write_report(results):
    os.makedirs(config.DOCS_DIR, exist_ok=True)
    out_path = os.path.join(config.DOCS_DIR, "data_profile.md")

    lines = []
    lines.append("# Data profile — raw Olist CSVs")
    lines.append("")
    lines.append("Real row counts and columns for the 9 raw CSVs in `data/raw`,")
    lines.append("read with Spark via `scripts/profile_data.py`.")
    lines.append("")
    lines.append(
        "Note: the CSVs are read with `multiLine=True`. `olist_order_reviews` has"
    )
    lines.append(
        "review comments containing newlines; without `multiLine` Spark splits them"
    )
    lines.append(
        "into extra rows (99,224 becomes 104,162). The bronze read must use the same"
    )
    lines.append("option.")
    lines.append("")
    lines.append("| File | Rows | Columns |")
    lines.append("| --- | ---: | ---: |")
    for r in results:
        lines.append(f"| {r['file']} | {r['rows']:,} | {len(r['columns'])} |")
    lines.append("")

    for r in results:
        lines.append(f"## {r['file']}")
        lines.append("")
        lines.append(f"- rows: {r['rows']:,}")
        lines.append(f"- columns: {', '.join(r['columns'])}")
        lines.append("")

    with open(out_path, "w") as f:
        f.write("\n".join(lines))
    print(f"\nWrote {out_path}")


if __name__ == "__main__":
    main()
