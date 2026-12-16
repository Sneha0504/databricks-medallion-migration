"""Unit tests for the data quality checks.

Each of the 5 checks is tried on a tiny passing fixture and a tiny failing one.
"""

from src.quality import (
    check_accepted_values,
    check_not_null,
    check_referential_integrity,
    check_unique,
    check_value_range,
)


def test_check_not_null(spark):
    good = spark.createDataFrame([("a",), ("b",)], ["k"])
    bad = spark.createDataFrame([("a",), (None,)], ["k"])

    assert check_not_null(good, "k", "silver", "t")["passed"] is True
    res = check_not_null(bad, "k", "silver", "t")
    assert res["passed"] is False
    assert res["observed"] == 1


def test_check_unique(spark):
    good = spark.createDataFrame([("a",), ("b",)], ["k"])
    bad = spark.createDataFrame([("a",), ("a",)], ["k"])

    assert check_unique(good, ["k"], "silver", "t")["passed"] is True
    assert check_unique(bad, ["k"], "silver", "t")["passed"] is False


def test_check_referential_integrity(spark):
    parent = spark.createDataFrame([("a",), ("b",)], ["pk"])
    good_child = spark.createDataFrame([("a",), ("b",)], ["fk"])
    bad_child = spark.createDataFrame([("a",), ("zzz",)], ["fk"])  # orphan

    assert check_referential_integrity(
        good_child, "fk", parent, "pk", "gold", "t"
    )["passed"] is True
    res = check_referential_integrity(bad_child, "fk", parent, "pk", "gold", "t")
    assert res["passed"] is False
    assert res["observed"] == 1


def test_check_accepted_values(spark):
    allowed = {"delivered", "shipped", "canceled"}
    good = spark.createDataFrame([("delivered",), ("shipped",)], ["status"])
    bad = spark.createDataFrame([("delivered",), ("exploded",)], ["status"])

    assert check_accepted_values(good, "status", allowed, "gold", "t")["passed"] is True
    assert check_accepted_values(bad, "status", allowed, "gold", "t")["passed"] is False


def test_check_value_range(spark):
    good = spark.createDataFrame([(10.0,), (20.0,)], ["price"])
    bad = spark.createDataFrame([(10.0,), (-5.0,)], ["price"])  # negative

    assert check_value_range(good, "price", 0, None, "gold", "t")["passed"] is True
    res = check_value_range(bad, "price", 0, None, "gold", "t")
    assert res["passed"] is False
    assert res["observed"] == 1
