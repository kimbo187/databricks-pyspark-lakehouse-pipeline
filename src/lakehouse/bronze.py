"""Bronze layer: store the source files as they arrived, plus audit columns.

Every source column is kept as text. Types are applied in Silver, where a value
that cannot be parsed can be quarantined instead of silently becoming NULL.
"""

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.io import write_table
from lakehouse.quality import assert_columns_match, assert_not_empty

logger = logging.getLogger(__name__)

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


def run_bronze(
    spark: SparkSession, raw_path: str, bronze_path: str, file_format: str
) -> dict[str, int]:
    """Load all source files into Bronze and return the row count per table."""
    counts = {}
    for table, columns in SOURCE_COLUMNS.items():
        source = f"{raw_path}/{table}.csv"
        raw = read_raw_csv(spark, source)
        assert_columns_match(raw, columns, f"raw.{table}")
        assert_not_empty(raw, f"raw.{table}")

        write_table(add_audit_columns(raw, source), f"{bronze_path}/{table}", file_format)
        counts[table] = raw.count()
        logger.info("bronze.%s: %d rows", table, counts[table])
    return counts
