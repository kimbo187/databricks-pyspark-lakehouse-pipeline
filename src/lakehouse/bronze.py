"""Bronze layer: store the source files as they arrived, plus audit columns.

Every source column is kept as text. Types are applied in Silver, where a value
that cannot be parsed can be quarantined instead of silently becoming NULL.
"""

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.quality import assert_columns_match, assert_not_empty
from lakehouse.storage import Lakehouse, with_batch_id

logger = logging.getLogger(__name__)

# Sorts before every dated batch, such as "2026-06-01".
FULL_LOAD = "0000-00-00"

SOURCE_COLUMNS = {
    "customers": ["customer_id", "customer_name", "email", "city", "country", "signup_date"],
    "products": ["product_id", "product_name", "category", "list_price"],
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


def read_raw_csv(spark: SparkSession, path: str) -> DataFrame:
    """Read a CSV file with every column as text."""
    return spark.read.option("header", True).option("inferSchema", False).csv(path)


def add_audit_columns(df: DataFrame, source_path: str) -> DataFrame:
    """Record where each row came from and when it was loaded."""
    return (
        df.withColumn("_source_file", F.lit(source_path))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_ingestion_date", F.current_date())
    )


def load_source(lake: Lakehouse, table: str, folder: str, batch_id: str) -> DataFrame:
    """Read one source file, check its columns and add audit columns."""
    source = f"{folder}/{table}.csv"
    raw = read_raw_csv(lake.spark, source)
    assert_columns_match(raw, SOURCE_COLUMNS[table], f"raw.{table}")
    assert_not_empty(raw, f"raw.{table}")
    return with_batch_id(add_audit_columns(raw, source), batch_id)


def run_bronze(lake: Lakehouse) -> dict[str, int]:
    """Load all source files into Bronze and return the row count per table."""
    counts = {}
    for table in SOURCE_COLUMNS:
        lake.replace(load_source(lake, table, lake.raw, FULL_LOAD), "bronze", table)
        counts[table] = lake.read("bronze", table).count()
        logger.info("bronze.%s: %d rows", table, counts[table])
    return counts
