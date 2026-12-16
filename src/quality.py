"""Reusable data quality checks for the medallion layers.

Each check is a plain function that takes one (or two) DataFrames plus the
layer/table it is checking, and returns a single result row as a dict with the
same shape:

    {
        "layer":      "silver" / "gold",
        "table":      e.g. "orders",
        "check_name": a short name for this specific check,
        "check_type": "not_null" / "unique" / "referential_integrity" /
                      "value_range" / "accepted_values",
        "passed":     True if nothing failed,
        "observed":   the failing row count (0 means all good),
        "details":    a short human-readable note about what was checked,
    }

The runner (scripts/run_quality.py) calls these across the layers and writes
every result row to the gold.quality_results Delta table. Keeping the functions
DataFrame-in / dict-out means they are easy to read and easy to unit test.
"""

from pyspark.sql import functions as F


def _result(layer, table, check_name, check_type, observed, details):
    """Build one result dict. passed is True when observed (the failing count) is 0."""
    return {
        "layer": layer,
        "table": table,
        "check_name": check_name,
        "check_type": check_type,
        "passed": observed == 0,
        "observed": int(observed),
        "details": details,
    }


def check_not_null(df, col, layer, table):
    """Fail if `col` has any null values. observed = number of null rows."""
    nulls = df.filter(F.col(col).isNull()).count()
    return _result(
        layer, table,
        check_name=f"not_null_{col}",
        check_type="not_null",
        observed=nulls,
        details=f"null count in {col}",
    )


def check_unique(df, cols, layer, table):
    """Fail if the key `cols` are not unique.

    observed = number of key values that appear more than once (0 = unique).
    """
    dupes = df.groupBy(*cols).count().filter(F.col("count") > 1).count()
    return _result(
        layer, table,
        check_name="unique_" + "_".join(cols),
        check_type="unique",
        observed=dupes,
        details="duplicate key values for (" + ", ".join(cols) + ")",
    )


def check_referential_integrity(child_df, child_col, parent_df, parent_col, layer, table):
    """Fail if any non-null `child_col` value is missing from the parent key.

    Null child values are ignored on purpose (a null FK means "no related row",
    e.g. an order with no items has a null primary_seller_id). observed = number
    of orphan child rows.
    """
    child = (
        child_df.select(F.col(child_col).alias("k"))
        .where(F.col("k").isNotNull())
    )
    parent = parent_df.select(F.col(parent_col).alias("k")).distinct()
    orphans = child.join(parent, on="k", how="left_anti").count()
    return _result(
        layer, table,
        check_name=f"ri_{child_col}_to_{parent_col}",
        check_type="referential_integrity",
        observed=orphans,
        details=f"{table}.{child_col} -> {parent_col}",
    )


def check_value_range(df, col, min_val, max_val, layer, table):
    """Fail if `col` falls outside [min_val, max_val].

    Either bound can be None to mean "no bound on that side". Null values are
    ignored (nulls are a not_null concern, not a range concern). observed =
    number of out-of-range rows.
    """
    cond = F.lit(False)
    if min_val is not None:
        cond = cond | (F.col(col) < F.lit(min_val))
    if max_val is not None:
        cond = cond | (F.col(col) > F.lit(max_val))

    bad = df.filter(F.col(col).isNotNull() & cond).count()

    low = "-inf" if min_val is None else str(min_val)
    high = "+inf" if max_val is None else str(max_val)
    return _result(
        layer, table,
        check_name=f"range_{col}",
        check_type="value_range",
        observed=bad,
        details=f"{col} expected in [{low}, {high}]",
    )


def check_accepted_values(df, col, allowed_set, layer, table):
    """Fail if `col` has any non-null value outside `allowed_set`.

    observed = number of rows with an unexpected value.
    """
    allowed = list(allowed_set)
    bad = df.filter(F.col(col).isNotNull() & ~F.col(col).isin(allowed)).count()
    return _result(
        layer, table,
        check_name=f"accepted_values_{col}",
        check_type="accepted_values",
        observed=bad,
        details=f"{col} expected in {sorted(allowed)}",
    )
