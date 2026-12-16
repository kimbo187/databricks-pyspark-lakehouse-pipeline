"""Gold layer: tables ready for reporting.

Revenue means the net amount (after discount) of completed orders.
"""

import logging

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from lakehouse.io import read_table, write_table
from lakehouse.quality import DataQualityError, assert_not_empty

logger = logging.getLogger(__name__)

MONEY = "decimal(18,2)"


def _revenue() -> Column:
    return F.sum("net_amount").cast(MONEY).alias("revenue")


def _orders() -> Column:
    return F.countDistinct("order_id").alias("orders")


def _average_order_value() -> Column:
    """Revenue per order, not per order line."""
    return (F.sum("net_amount") / F.countDistinct("order_id")).cast(MONEY).alias("avg_order_value")


def _percent(numerator: Column, denominator: Column) -> Column:
    return F.round(numerator / denominator * 100, 2).cast("double")


def _completed(sales_fact: DataFrame) -> DataFrame:
    return sales_fact.filter(F.col("status") == "completed")


def build_sales_fact(
    orders: DataFrame, order_items: DataFrame, products: DataFrame, customers: DataFrame
) -> DataFrame:
    """One row per order line, for all order statuses."""
    gross = F.col("quantity") * F.col("unit_price")
    return (
        order_items.join(orders, "order_id")
        .join(F.broadcast(products), "product_id")
        .join(F.broadcast(customers), "customer_id")
        .select(
            "order_item_id",
            "order_id",
            "order_date",
            "status",
            "channel",
            "customer_id",
            "customer_name",
            "city",
            "country",
            "product_id",
            "product_name",
            "category",
            "quantity",
            "unit_price",
            "discount",
            gross.cast(MONEY).alias("gross_amount"),
            (gross * F.col("discount")).cast(MONEY).alias("discount_amount"),
        )
        .withColumn("net_amount", (F.col("gross_amount") - F.col("discount_amount")).cast(MONEY))
    )


def build_daily_sales(sales_fact: DataFrame) -> DataFrame:
    return (
        _completed(sales_fact)
        .groupBy("order_date")
        .agg(_orders(), _revenue(), _average_order_value())
    )


def build_monthly_revenue(sales_fact: DataFrame) -> DataFrame:
    """Monthly revenue with growth. Months without sales are included as zero, so growth
    always compares with the previous calendar month."""
    monthly = (
        _completed(sales_fact)
        .groupBy(F.trunc("order_date", "month").alias("month"))
        .agg(_orders(), _revenue())
    )
    calendar = monthly.agg(F.min("month").alias("first"), F.max("month").alias("last")).select(
        F.explode(F.expr("sequence(first, last, interval 1 month)")).alias("month")
    )
    by_month = Window.orderBy("month")
    previous = F.col("revenue_prev_month")
    return (
        calendar.join(monthly, "month", "left")
        .withColumn("orders", F.coalesce("orders", F.lit(0)))
        .withColumn("revenue", F.coalesce("revenue", F.lit(0)).cast(MONEY))
        .withColumn("revenue_prev_month", F.lag("revenue").over(by_month))
        .withColumn(
            "mom_growth_pct",
            F.when(previous > 0, _percent(F.col("revenue") - previous, previous)),
        )
        .withColumn(
            "cumulative_revenue",
            F.sum("revenue")
            .over(by_month.rowsBetween(Window.unboundedPreceding, Window.currentRow))
            .cast(MONEY),
        )
    )


def build_product_performance(sales_fact: DataFrame) -> DataFrame:
    return (
        _completed(sales_fact)
        .groupBy("product_id", "product_name", "category")
        .agg(
            F.sum("quantity").alias("units_sold"),
            _revenue(),
            (F.sum("discount_amount") / F.sum("gross_amount"))
            .cast("decimal(5,4)")
            .alias("avg_discount_rate"),
        )
        .withColumn(
            "revenue_share_pct",
            _percent(F.col("revenue"), F.sum("revenue").over(Window.partitionBy(F.lit(1)))),
        )
        .withColumn("revenue_rank", F.rank().over(Window.orderBy(F.desc("revenue"))))
    )


def build_customer_lifetime_value(sales_fact: DataFrame) -> DataFrame:
    """Historical revenue per customer, not a prediction.

    Segments: ``high_value`` from the 67th percentile, ``medium_value`` from the median,
    otherwise ``standard``.
    """
    customers = (
        _completed(sales_fact)
        .groupBy("customer_id", "customer_name", "city", "country")
        .agg(
            F.countDistinct("order_id").alias("completed_orders"),
            F.sum("net_amount").cast(MONEY).alias("customer_lifetime_value"),
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("last_order_date"),
        )
    )
    limits = customers.agg(
        F.expr("percentile(customer_lifetime_value, 0.50)").alias("_p50"),
        F.expr("percentile(customer_lifetime_value, 0.67)").alias("_p67"),
    )
    value = F.col("customer_lifetime_value")
    return (
        customers.crossJoin(F.broadcast(limits))
        .withColumn(
            "value_segment",
            F.when(value >= F.col("_p67"), "high_value")
            .when(value >= F.col("_p50"), "medium_value")
            .otherwise("standard"),
        )
        .drop("_p50", "_p67")
    )


def build_returns_analysis(sales_fact: DataFrame) -> DataFrame:
    """Return rate per category.

    Only delivered orders (completed or returned) can be returned, so cancelled and
    shipped orders are not part of the base.
    """
    returned = F.col("status") == "returned"
    return (
        sales_fact.filter(F.col("status").isin("completed", "returned"))
        .groupBy("category")
        .agg(
            F.countDistinct("order_id").alias("delivered_orders"),
            F.countDistinct(F.when(returned, F.col("order_id"))).alias("returned_orders"),
            F.sum("net_amount").cast(MONEY).alias("delivered_amount"),
            F.sum(F.when(returned, F.col("net_amount")).otherwise(0))
            .cast(MONEY)
            .alias("returned_amount"),
        )
        .withColumn(
            "return_rate_pct", _percent(F.col("returned_orders"), F.col("delivered_orders"))
        )
    )


def build_channel_performance(sales_fact: DataFrame) -> DataFrame:
    return (
        _completed(sales_fact).groupBy("channel").agg(_orders(), _revenue(), _average_order_value())
    )


AGGREGATES = {
    "daily_sales": build_daily_sales,
    "monthly_revenue": build_monthly_revenue,
    "product_performance": build_product_performance,
    "customer_lifetime_value": build_customer_lifetime_value,
    "channel_performance": build_channel_performance,
}


def assert_revenue_agrees(tables: dict[str, DataFrame]) -> None:
    """Every revenue table must add up to the same total as the fact table."""
    expected = _completed(tables["sales_fact"]).agg(F.sum("net_amount")).first()[0]
    for name in AGGREGATES:
        column = "customer_lifetime_value" if name == "customer_lifetime_value" else "revenue"
        actual = tables[name].agg(F.sum(column)).first()[0]
        if actual != expected:
            raise DataQualityError(f"gold.{name} revenue is {actual}, expected {expected}")


def run_gold(
    spark: SparkSession, silver_path: str, gold_path: str, file_format: str
) -> dict[str, int]:
    """Build all Gold tables and return the row count per table."""
    silver = {
        table: read_table(spark, f"{silver_path}/{table}", file_format)
        for table in ("orders", "order_items", "products", "customers")
    }
    sales_fact = build_sales_fact(**silver).cache()

    tables = {"sales_fact": sales_fact, "returns_analysis": build_returns_analysis(sales_fact)}
    tables |= {name: build(sales_fact) for name, build in AGGREGATES.items()}

    if sales_fact.count() != silver["order_items"].count():
        raise DataQualityError("gold.sales_fact lost or duplicated order lines in the joins")
    assert_revenue_agrees(tables)

    counts = {}
    for name, df in tables.items():
        assert_not_empty(df, f"gold.{name}")
        write_table(df, f"{gold_path}/{name}", file_format)
        counts[name] = df.count()
        logger.info("gold.%s: %d rows", name, counts[name])

    sales_fact.unpersist()
    return counts
