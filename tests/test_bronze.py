"""Unit tests for the bronze reader on tiny CSV fixtures written to tmp_path."""

import pytest

from src.bronze import read_raw_csv

GOOD_SELLERS_CSV = (
    "seller_id,seller_zip_code_prefix,seller_city,seller_state\n"
    "s1,01310,sao paulo,SP\n"
    "s2,22000,rio de janeiro,RJ\n"
)

# same data but the first column is renamed, so the header no longer matches
# the enforced schema.
BAD_HEADER_CSV = (
    "seller_code,seller_zip_code_prefix,seller_city,seller_state\n"
    "s1,01310,sao paulo,SP\n"
)


def test_read_adds_housekeeping_columns(spark, tmp_path):
    path = tmp_path / "sellers.csv"
    path.write_text(GOOD_SELLERS_CSV)

    df = read_raw_csv(spark, "sellers", str(path))

    # housekeeping columns are added
    assert "_source_file" in df.columns
    assert "_load_timestamp" in df.columns

    rows = df.collect()
    assert len(rows) == 2
    # _source_file carries the CSV file name
    assert rows[0]["_source_file"] == "sellers.csv"


def test_header_mismatch_fails(spark, tmp_path):
    path = tmp_path / "bad_sellers.csv"
    path.write_text(BAD_HEADER_CSV)

    # with enforceSchema=False + FAILFAST, a renamed/reordered header is caught.
    # The check fires when the read is executed, so trigger an action.
    with pytest.raises(Exception):
        read_raw_csv(spark, "sellers", str(path)).collect()
