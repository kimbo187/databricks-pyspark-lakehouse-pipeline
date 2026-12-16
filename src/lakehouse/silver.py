"""Silver layer: typed, deduplicated and validated tables.

Rows that break a rule are written to a quarantine table together with the reason.
Each run checks that Bronze = Silver + quarantine + duplicates, so no row disappears
without a trace.
"""

import logging
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.io import read_table, write_table
from lakehouse.quality import (
    assert_no_nulls,
    assert_not_empty,
    assert_reconciles,
    assert_unique,
    deduplicate,
    split_by_rules,
)

logger = logging.getLogger(__name__)

STATUSES = ["completed", "cancelled", "returned", "shipped"]
CHANNELS = ["web", "mobile", "store", "partner"]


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


def run_silver(
    spark: SparkSession, bronze_path: str, silver_path: str, quarantine_path: str, file_format: str
) -> dict[str, SilverResult]:
    """Build all Silver tables. Parents are built first, so children can be checked."""
    results: dict[str, SilverResult] = {}

    def bronze(table: str) -> DataFrame:
        return read_table(spark, f"{bronze_path}/{table}", file_format)

    def publish(table: str, split: tuple[DataFrame, DataFrame], required: list[str]) -> DataFrame:
        key = required[0]
        valid, rejected = split
        valid.cache()
        rejected.cache()

        assert_not_empty(valid, f"silver.{table}")
        assert_no_nulls(valid, required, f"silver.{table}")
        assert_unique(valid, [key], f"silver.{table}")

        source = bronze(table)
        n_source = source.count()
        keyed = source.select(_cast(key, "int")).filter(F.col(key).isNotNull())
        result = SilverResult(
            source=n_source,
            valid=valid.count(),
            rejected=rejected.count(),
            duplicates=keyed.count() - keyed.distinct().count(),
        )
        assert_reconciles(
            result.source,
            {
                "valid": result.valid,
                "rejected": result.rejected,
                "duplicates": result.duplicates,
            },
            f"silver.{table}",
        )

        write_table(valid, f"{silver_path}/{table}", file_format)
        write_table(rejected, f"{quarantine_path}/{table}", file_format)
        valid.unpersist()
        rejected.unpersist()

        results[table] = result
        logger.info("silver.%s: %s", table, result)
        return read_table(spark, f"{silver_path}/{table}", file_format)

    customers = publish("customers", clean_customers(bronze("customers")), ["customer_id"])
    products = publish(
        "products", clean_products(bronze("products")), ["product_id", "product_name", "category"]
    )
    orders = publish(
        "orders",
        clean_orders(bronze("orders"), customers),
        ["order_id", "customer_id", "order_date", "status", "channel"],
    )
    publish(
        "order_items",
        clean_order_items(bronze("order_items"), orders, products),
        ["order_item_id", "order_id", "product_id", "quantity", "unit_price", "discount"],
    )
    return results
