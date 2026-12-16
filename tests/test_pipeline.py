"""End-to-end tests on the sample data in ``data/raw``."""

import shutil
from pathlib import Path

import pytest
import yaml
from pyspark.sql import functions as F

from lakehouse.config import LakehousePaths
from lakehouse.pipeline import run_pipeline
from lakehouse.quality import DataQualityError

PROJECT_ROOT = Path(__file__).resolve().parents[1]
QUERIES = [
    query.strip()
    for query in (PROJECT_ROOT / "sql" / "gold_kpi_queries.sql").read_text().split(";")
    if query.strip()
]


def test_every_source_row_is_accounted_for(pipeline_run):
    _, (bronze, silver, _) = pipeline_run
    for table, result in silver.items():
        assert result.source == bronze[table]
        assert result.source == result.valid + result.rejected + result.duplicates
        assert result.valid > 0


def test_quarantined_rows_have_a_reason(spark, pipeline_run):
    paths, (_, silver, _) = pipeline_run
    orders = spark.read.parquet(f"{paths.quarantine}/orders")
    assert orders.count() == silver["orders"].rejected > 0
    assert orders.filter(F.col("_reject_reason").isNull()).isEmpty()


def test_every_sale_has_a_customer_and_a_product(spark, pipeline_run):
    paths, _ = pipeline_run
    fact = spark.read.parquet(f"{paths.gold}/sales_fact")
    assert fact.filter("customer_name IS NULL OR product_name IS NULL").isEmpty()


def test_tables_match_the_data_catalog(spark, pipeline_run):
    paths, _ = pipeline_run
    catalog = yaml.safe_load((PROJECT_ROOT / "docs" / "data_catalog.yaml").read_text())
    for layer, path in (("silver", paths.silver), ("gold", paths.gold)):
        for table, entry in catalog[layer].items():
            df = spark.read.parquet(f"{path}/{table}")
            assert sorted(df.dtypes) == sorted(entry["columns"].items()), f"{layer}.{table}"
            assert df.count() == df.select(entry["key"]).distinct().count(), f"{layer}.{table}"


def test_rerun_gives_the_same_result(spark, pipeline_run):
    paths, first = pipeline_run
    before = spark.read.parquet(f"{paths.gold}/customer_lifetime_value").collect()
    assert run_pipeline(spark, paths) == first
    after = spark.read.parquet(f"{paths.gold}/customer_lifetime_value").collect()
    assert sorted(before) == sorted(after)


def test_changed_source_schema_stops_the_run(spark, tmp_path):
    raw = tmp_path / "raw"
    shutil.copytree(PROJECT_ROOT / "data" / "raw", raw)
    customers = raw / "customers.csv"
    customers.write_text(customers.read_text().replace("email", "mail", 1))
    with pytest.raises(DataQualityError, match="raw.customers has unexpected columns"):
        run_pipeline(spark, LakehousePaths(str(raw), str(tmp_path / "lakehouse")))


@pytest.mark.parametrize("query", QUERIES, ids=lambda q: q.splitlines()[0].lstrip("- "))
def test_kpi_queries_return_rows(spark, pipeline_run, query):
    paths, (_, _, gold) = pipeline_run
    for table in gold:
        spark.read.parquet(f"{paths.gold}/{table}").createOrReplaceTempView(f"gold_{table}")
    assert not spark.sql(query).isEmpty()
