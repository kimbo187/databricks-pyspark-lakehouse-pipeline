"""End-to-end tests of the full load on the sample data in ``data/raw``."""

import shutil
from pathlib import Path

import pytest
import yaml
from pyspark.sql import functions as F

from lakehouse.gold import AGGREGATES
from lakehouse.pipeline import run_full
from lakehouse.quality import DataQualityError
from lakehouse.storage import Lakehouse

PROJECT_ROOT = Path(__file__).resolve().parents[1]
GOLD_TABLES = ["sales_fact", "returns_analysis", *AGGREGATES]
QUERIES = [
    query.strip()
    for query in (PROJECT_ROOT / "sql" / "gold_kpi_queries.sql").read_text().split(";")
    if query.strip()
]


def test_every_source_row_is_accounted_for(full_load):
    lake, silver = full_load
    for table, result in silver.items():
        assert result.source == lake.read("bronze", table).count()
        assert result.source == result.valid + result.rejected + result.duplicates
        assert result.valid == lake.read("silver", table).count() > 0


def test_quarantined_rows_have_a_reason(full_load):
    lake, silver = full_load
    orders = lake.read("quarantine", "orders")
    assert orders.count() == silver["orders"].rejected > 0
    assert orders.filter(F.col("_reject_reason").isNull()).isEmpty()


def test_every_sale_has_a_customer_and_a_product(full_load):
    lake, _ = full_load
    fact = lake.read("gold", "sales_fact")
    assert fact.filter("customer_name IS NULL OR product_name IS NULL").isEmpty()


def test_tables_match_the_data_catalog(full_load):
    lake, _ = full_load
    catalog = yaml.safe_load((PROJECT_ROOT / "docs" / "data_catalog.yaml").read_text())
    for layer in ("silver", "gold"):
        for table, entry in catalog[layer].items():
            df = lake.read(layer, table)
            assert sorted(df.dtypes) == sorted(entry["columns"].items()), f"{layer}.{table}"
            assert df.count() == df.select(entry["key"]).distinct().count(), f"{layer}.{table}"


def test_rerun_gives_the_same_result(full_load):
    lake, first = full_load
    before = lake.read("gold", "customer_lifetime_value").collect()
    assert run_full(lake) == first
    assert sorted(before) == sorted(lake.read("gold", "customer_lifetime_value").collect())


def test_changed_source_schema_stops_the_run(spark, raw_folder, tmp_path):
    raw = tmp_path / "raw"
    shutil.copytree(raw_folder, raw)
    customers = raw / "customers.csv"
    customers.write_text(customers.read_text().replace("email", "mail", 1))
    with pytest.raises(DataQualityError, match="raw.customers has unexpected columns"):
        run_full(Lakehouse(spark, raw=str(raw), path=str(tmp_path / "lakehouse")))


@pytest.mark.parametrize("query", QUERIES, ids=lambda q: q.splitlines()[0].lstrip("- "))
def test_kpi_queries_return_rows(spark, full_load, query):
    lake, _ = full_load
    for table in GOLD_TABLES:
        lake.read("gold", table).createOrReplaceTempView(f"gold_{table}")
    assert not spark.sql(query).isEmpty()


def test_lakehouse_needs_one_location(spark):
    with pytest.raises(ValueError, match="either path or schema"):
        Lakehouse(spark, raw="raw")
    with pytest.raises(ValueError, match="delta"):
        Lakehouse(spark, raw="raw", schema="main.shop")
