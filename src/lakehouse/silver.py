"""Silver layer: typed, deduplicated and validated tables.

Rows that break a rule are written to a quarantine table together with the reason.
Each run checks that Bronze = Silver + quarantine + duplicates, so no row disappears
without a trace.
"""

import logging
from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from lakehouse.bronze import FULL_LOAD
from lakehouse.quality import (
    assert_no_nulls,
    assert_not_empty,
    assert_reconciles,
    assert_unique,
    deduplicate,
    split_by_rules,
)
from lakehouse.storage import Lakehouse, with_batch_id

logger = logging.getLogger(__name__)

STATUSES = ["completed", "cancelled", "returned", "shipped"]
CHANNELS = ["web", "mobile", "store", "partner"]

# Columns that must never be empty. The first one is the key.
REQUIRED = {
    "customers": ["customer_id"],
    "products": ["product_id", "product_name", "category"],
    "orders": ["order_id", "customer_id", "order_date", "status", "channel"],
    "order_items": [
        "order_item_id",
        "order_id",
        "product_id",
        "quantity",
        "unit_price",
        "discount",
    ],
}


@dataclass(frozen=True)
class SilverResult:
    """Row counts for one table."""

    source: int
    valid: int
    rejected: int
    duplicates: int


def _text(name: str) -> Column:
    """Trim whitespace and turn empty strings into NULL."""
    trimmed = F.trim(F.col(name))
    return F.when(trimmed != "", trimmed).alias(name)


def _cast(name: str, data_type: str) -> Column:
    """Cast to a type. Unparseable values become NULL and are caught by the rules."""
    return F.expr(f"try_cast(trim({name}) AS {data_type})").alias(name)


def _exists_in(df: DataFrame, parent: DataFrame, key: str, flag: str) -> DataFrame:
    """Add a boolean column telling whether ``key`` exists in the parent table."""
    keys = parent.select(key).distinct().withColumn(flag, F.lit(True))
    return df.join(keys, on=key, how="left")


def clean_customers(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """A missing email does not reject the customer: their orders are still real revenue."""
    typed = bronze.select(
        _cast("customer_id", "int"),
        _text("customer_name"),
        F.lower(_text("email")).alias("email"),
        _text("city"),
        _text("country"),
        _cast("signup_date", "date"),
    )
    return split_by_rules(
        deduplicate(typed, "customer_id"),
        {"missing_customer_id": F.col("customer_id").isNotNull()},
    )


def clean_products(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    typed = bronze.select(
        _cast("product_id", "int"),
        _text("product_name"),
        _text("category"),
        _cast("list_price", "decimal(12,2)"),
    )
    return split_by_rules(
        deduplicate(typed, "product_id"),
        {
            "missing_product_id": F.col("product_id").isNotNull(),
            "invalid_list_price": F.col("list_price") > 0,
        },
    )


def clean_orders(bronze: DataFrame, customers: DataFrame) -> tuple[DataFrame, DataFrame]:
    typed = bronze.select(
        _cast("order_id", "int"),
        _cast("customer_id", "int"),
        _cast("order_date", "date"),
        F.lower(_text("status")).alias("status"),
        F.lower(_text("channel")).alias("channel"),
    )
    checked = _exists_in(deduplicate(typed, "order_id"), customers, "customer_id", "_has_customer")
    valid, rejected = split_by_rules(
        checked,
        {
            "missing_order_id": F.col("order_id").isNotNull(),
            "missing_customer_id": F.col("customer_id").isNotNull(),
            "invalid_order_date": F.col("order_date").isNotNull(),
            "invalid_status": F.col("status").isin(STATUSES),
            "invalid_channel": F.col("channel").isin(CHANNELS),
            "unknown_customer": F.col("_has_customer"),
        },
    )
    return valid.drop("_has_customer"), rejected.drop("_has_customer")


def clean_order_items(
    bronze: DataFrame, orders: DataFrame, products: DataFrame
) -> tuple[DataFrame, DataFrame]:
    typed = bronze.select(
        _cast("order_item_id", "int"),
        _cast("order_id", "int"),
        _cast("product_id", "int"),
        _cast("quantity", "int"),
        _cast("unit_price", "decimal(12,2)"),
        _cast("discount", "decimal(5,4)"),
    )
    checked = _exists_in(deduplicate(typed, "order_item_id"), orders, "order_id", "_has_order")
    checked = _exists_in(checked, products, "product_id", "_has_product")
    valid, rejected = split_by_rules(
        checked,
        {
            "missing_order_item_id": F.col("order_item_id").isNotNull(),
            "missing_order_id": F.col("order_id").isNotNull(),
            "invalid_quantity": F.col("quantity") > 0,
            "invalid_unit_price": F.col("unit_price") > 0,
            "invalid_discount": F.col("discount").between(0, 1),
            "unknown_product": F.col("_has_product"),
            "order_not_in_silver": F.col("_has_order"),
        },
    )
    flags = ("_has_order", "_has_product")
    return valid.drop(*flags), rejected.drop(*flags)


def check_split(
    table: str, source: DataFrame, split: tuple[DataFrame, DataFrame], required: list[str]
) -> SilverResult:
    """Run the quality gates for one table. ``required`` starts with the key column."""
    key = required[0]
    valid, rejected = split
    assert_no_nulls(valid, required, f"silver.{table}")
    assert_unique(valid, [key], f"silver.{table}")

    keyed = source.select(_cast(key, "int")).filter(F.col(key).isNotNull())
    result = SilverResult(
        source=source.count(),
        valid=valid.count(),
        rejected=rejected.count(),
        duplicates=keyed.count() - keyed.distinct().count(),
    )
    assert_reconciles(
        result.source,
        {"valid": result.valid, "rejected": result.rejected, "duplicates": result.duplicates},
        f"silver.{table}",
    )
    logger.info("silver.%s: %s", table, result)
    return result


def build_silver(
    source: Callable[[str], DataFrame | None],
    current: Callable[[str], DataFrame],
    publish: Callable[[str, DataFrame, DataFrame], None],
) -> dict[str, SilverResult]:
    """Clean, check and publish each table. Parents come first, so children can be checked.

    ``source`` returns the Bronze rows to process, or ``None`` when there are none.
    ``current`` returns a published Silver table.
    """
    cleaners = {
        "customers": lambda df: clean_customers(df),
        "products": lambda df: clean_products(df),
        "orders": lambda df: clean_orders(df, current("customers")),
        "order_items": lambda df: clean_order_items(df, current("orders"), current("products")),
    }
    results = {}
    for table, clean in cleaners.items():
        bronze = source(table)
        if bronze is None:
            continue
        valid, rejected = clean(bronze)
        results[table] = check_split(table, bronze, (valid, rejected), REQUIRED[table])
        publish(table, valid, rejected)
    return results


def run_silver(lake: Lakehouse) -> dict[str, SilverResult]:
    """Rebuild all Silver and quarantine tables from Bronze."""

    def publish(table: str, valid: DataFrame, rejected: DataFrame) -> None:
        assert_not_empty(valid, f"silver.{table}")
        lake.replace(with_batch_id(valid, FULL_LOAD), "silver", table)
        lake.replace(with_batch_id(rejected, FULL_LOAD), "quarantine", table)

    return build_silver(
        source=lambda table: lake.read("bronze", table),
        current=lambda table: lake.read("silver", table),
        publish=publish,
    )
