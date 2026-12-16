from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession

from lakehouse.config import LakehousePaths
from lakehouse.pipeline import run_pipeline

PROJECT_ROOT = Path(__file__).resolve().parents[1]

SALES_FACT_SCHEMA = """
    order_id int, order_date date, status string, channel string,
    customer_id int, customer_name string, city string, country string,
    product_id int, product_name string, category string, quantity int,
    discount decimal(5,4), gross_amount decimal(18,2),
    discount_amount decimal(18,2), net_amount decimal(18,2)
"""


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.appName("lakehouse-tests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def text_df(spark):
    """Create a DataFrame where every column is text, as in Bronze."""

    def make(columns: str, *rows: tuple) -> DataFrame:
        names = columns.split()
        return spark.createDataFrame(rows, ", ".join(f"{name} string" for name in names))

    return make


@pytest.fixture
def sales_fact(spark):
    """Create a small fact table from ``(order_id, date, net_amount)`` and overrides."""

    def make(*lines: dict) -> DataFrame:
        rows = []
        for line in lines:
            net = Decimal(str(line["net"]))
            row = {
                "order_date": date(2024, 1, 1),
                "status": "completed",
                "channel": "web",
                "customer_id": 1,
                "product_id": 1,
                "category": "Audio",
                **{k: v for k, v in line.items() if k != "net"},
            }
            rows.append(
                (
                    row["order_id"],
                    row["order_date"],
                    row["status"],
                    row["channel"],
                    row["customer_id"],
                    f"Customer {row['customer_id']}",
                    "Stockholm",
                    "Sweden",
                    row["product_id"],
                    f"Product {row['product_id']}",
                    row["category"],
                    1,
                    Decimal("0"),
                    net,
                    Decimal("0"),
                    net,
                )
            )
        return spark.createDataFrame(rows, SALES_FACT_SCHEMA)

    return make


@pytest.fixture(scope="session")
def pipeline_run(spark, tmp_path_factory):
    """Run the full pipeline once on the sample data and share the result."""
    paths = LakehousePaths(
        raw=str(PROJECT_ROOT / "data" / "raw"),
        lakehouse=str(tmp_path_factory.mktemp("lakehouse")),
    )
    return paths, run_pipeline(spark, paths)
