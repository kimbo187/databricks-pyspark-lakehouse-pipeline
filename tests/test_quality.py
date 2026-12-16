import pytest
from pyspark.sql import functions as F

from lakehouse.quality import (
    DataQualityError,
    assert_columns_match,
    assert_no_nulls,
    assert_not_empty,
    assert_reconciles,
    assert_unique,
    deduplicate,
    split_by_rules,
)


@pytest.fixture
def df(spark):
    return spark.createDataFrame(
        [(1, "a", 10), (2, None, -5), (2, "b", None)], "id int, n string, v int"
    )


def test_not_empty(df):
    assert_not_empty(df, "t")
    with pytest.raises(DataQualityError, match="t is empty"):
        assert_not_empty(df.limit(0), "t")


def test_no_nulls_reports_every_failing_column(df):
    assert_no_nulls(df, ["id"], "t")
    with pytest.raises(DataQualityError) as error:
        assert_no_nulls(df, ["id", "n", "v"], "t")
    assert "'n': 1" in str(error.value) and "'v': 1" in str(error.value)
    assert "'id'" not in str(error.value)


def test_unique(df):
    assert_unique(df, ["id", "n"], "t")
    with pytest.raises(DataQualityError, match="1 duplicate keys"):
        assert_unique(df, ["id"], "t")


@pytest.mark.parametrize("expected", [["id", "n"], ["id", "n", "v", "extra"]])
def test_columns_must_match_exactly(df, expected):
    assert_columns_match(df, ["v", "n", "id"], "t")
    with pytest.raises(DataQualityError, match="unexpected columns"):
        assert_columns_match(df, expected, "t")


def test_reconciliation_detects_lost_rows():
    assert_reconciles(10, {"valid": 8, "rejected": 2}, "t")
    with pytest.raises(DataQualityError, match="does not reconcile"):
        assert_reconciles(10, {"valid": 8, "rejected": 1}, "t")


def test_split_uses_first_failing_rule_and_treats_null_as_failed(df):
    valid, rejected = split_by_rules(
        df, {"missing_name": F.col("n").isNotNull(), "not_positive": F.col("v") > 0}
    )
    assert [r.id for r in valid.collect()] == [1]
    assert "_reject_reason" not in valid.columns
    reasons = {(r.n, r["_reject_reason"]) for r in rejected.collect()}
    assert reasons == {(None, "missing_name"), ("b", "not_positive")}


def test_deduplicate_is_repeatable_and_keeps_rows_without_key(spark):
    rows = [(1, "b"), (1, "a"), (None, "x"), (None, "y")]
    for order in (rows, rows[::-1]):
        result = deduplicate(spark.createDataFrame(order, "id int, n string"), "id").collect()
        assert sorted(r.n for r in result) == ["a", "x", "y"]
