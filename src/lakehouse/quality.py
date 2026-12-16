"""Data quality checks.

``assert_*`` functions are gates: they raise ``DataQualityError`` and stop the run.
``split_by_rules`` separates valid rows from rejected ones and records the reason.
"""

import logging
from collections.abc import Iterable, Mapping

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

logger = logging.getLogger(__name__)

REJECT_REASON = "_reject_reason"


class DataQualityError(ValueError):
    """Raised when a data quality gate fails."""


def assert_not_empty(df: DataFrame, table: str) -> None:
    if df.isEmpty():
        raise DataQualityError(f"{table} is empty")


def assert_columns_match(df: DataFrame, expected: Iterable[str], table: str) -> None:
    """Fail when the source has lost or gained columns."""
    actual, wanted = set(df.columns), set(expected)
    if actual != wanted:
        raise DataQualityError(
            f"{table} has unexpected columns: "
            f"missing={sorted(wanted - actual)}, extra={sorted(actual - wanted)}"
        )


def assert_no_nulls(df: DataFrame, columns: list[str], table: str) -> None:
    """Check all columns in a single pass over the data."""
    row = df.agg(*[F.count_if(F.col(c).isNull()).alias(c) for c in columns]).first()
    failures = {c: row[c] for c in columns if row[c]}
    if failures:
        raise DataQualityError(f"{table} has null values in required columns: {failures}")


def assert_unique(df: DataFrame, keys: list[str], table: str) -> None:
    duplicated = df.groupBy(*keys).count().filter("count > 1").count()
    if duplicated:
        raise DataQualityError(f"{table} has {duplicated} duplicate keys on {keys}")


def assert_reconciles(source: int, accounted_for: Mapping[str, int], table: str) -> None:
    """Every source row must be accounted for: kept, rejected or a duplicate."""
    total = sum(accounted_for.values())
    if source != total:
        raise DataQualityError(
            f"{table} does not reconcile: source={source}, accounted for={dict(accounted_for)}"
        )


def split_by_rules(df: DataFrame, rules: Mapping[str, Column]) -> tuple[DataFrame, DataFrame]:
    """Split rows into ``(valid, rejected)``.

    ``rules`` maps a reject reason to the condition a valid row must meet. A condition
    that evaluates to NULL counts as failed. The first failing rule becomes the reason.
    """
    reason = F.coalesce(
        *[F.when(~F.coalesce(ok, F.lit(False)), F.lit(name)) for name, ok in rules.items()]
    )
    tagged = df.withColumn(REJECT_REASON, reason)
    valid = tagged.filter(F.col(REJECT_REASON).isNull()).drop(REJECT_REASON)
    rejected = tagged.filter(F.col(REJECT_REASON).isNotNull())
    return valid, rejected


def deduplicate(df: DataFrame, key: str) -> DataFrame:
    """Keep one row per key. Ties are broken by column values, so the result is repeatable.

    Rows without a key are all kept, so that the validation rules can reject them.
    """
    window = Window.partitionBy(key).orderBy(*[F.col(c) for c in df.columns if c != key])
    return (
        df.withColumn("_row", F.row_number().over(window))
        .filter((F.col("_row") == 1) | F.col(key).isNull())
        .drop("_row")
    )
