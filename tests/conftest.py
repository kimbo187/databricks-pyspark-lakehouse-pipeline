import os
import shutil
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import DataFrame

from lakehouse.pipeline import create_spark_session, run_full
from lakehouse.storage import Lakehouse

PROJECT_ROOT = Path(__file__).resolve().parents[1]

SALES_FACT_SCHEMA = """
    order_id int, order_date date, status string, channel string,
    customer_id int, customer_name string, city string, country string,
    product_id int, product_name string, category string, quantity int,
    discount decimal(5,4), gross_amount decimal(18,2),
    discount_amount decimal(18,2), net_amount decimal(18,2)
"""


# Delta Lake needs files from Maven, so the delta tests are opt-in. CI always runs them.
WITH_DELTA = os.environ.get("LAKEHOUSE_TEST_DELTA") == "1"


def pytest_collection_modifyitems(items):
    for item in items:
        if "delta" in item.keywords and not WITH_DELTA:
            item.add_marker(pytest.mark.skip(reason="set LAKEHOUSE_TEST_DELTA=1 to run"))


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    os.chdir(tmp_path_factory.mktemp("spark"))  # keeps the local metastore out of the repository
    session = create_spark_session("delta" if WITH_DELTA else "parquet")
    session.conf.set("spark.sql.shuffle.partitions", "2")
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
def raw_folder(tmp_path_factory):
    """A copy of the sample data that tests can read but should not change."""
    folder = tmp_path_factory.mktemp("raw")
    shutil.copytree(PROJECT_ROOT / "data" / "raw", folder, dirs_exist_ok=True)
    return folder


@pytest.fixture(scope="session")
def full_load(spark, raw_folder, tmp_path_factory):
    """Run the full load once on the sample data and share the result."""
    lake = Lakehouse(spark, raw=str(raw_folder), path=str(tmp_path_factory.mktemp("lakehouse")))
    return lake, run_full(lake)
