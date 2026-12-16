"""Run the pipeline, from the command line or from the Databricks notebook.

lakehouse                                  full load to Parquet files
lakehouse --format delta --incremental     full load the first time, then new batches only
"""

import argparse
import logging
import time
from pathlib import Path

from pyspark.sql import SparkSession

from lakehouse.bronze import run_bronze
from lakehouse.gold import run_gold
from lakehouse.incremental import run_incremental
from lakehouse.silver import SilverResult, run_silver
from lakehouse.storage import Lakehouse


def create_spark_session(file_format: str = "parquet") -> SparkSession:
    """Create a local session. On Databricks, use the ``spark`` session that already exists."""
    builder = (
        SparkSession.builder.appName("lakehouse-pipeline")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", "4g")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if file_format == "delta":
        from delta import configure_spark_with_delta_pip

        # The default is 50 partitions per table log, which is slow for small local tables.
        builder = builder.config("spark.databricks.delta.snapshotPartitions", "2")
        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        builder = configure_spark_with_delta_pip(builder)
    return builder.getOrCreate()


def run_full(lake: Lakehouse) -> dict[str, SilverResult]:
    """Rebuild every table from the source files."""
    run_bronze(lake)
    silver = run_silver(lake)
    run_gold(lake)
    return silver


def run(lake: Lakehouse, incremental: bool = False) -> None:
    """Run the pipeline and print what was loaded."""
    if not incremental or not lake.exists("gold", "sales_fact"):
        print_result("Full load", run_full(lake))
    if incremental:
        batches = run_incremental(lake)
        for batch, result in batches.items():
            print_result(f"Batch {batch}", result)
        if not batches:
            print("\nNo new batches")
    print(f"\nRows in gold.sales_fact: {lake.read('gold', 'sales_fact').count():,}")


def print_result(title: str, result: dict[str, SilverResult]) -> None:
    print(f"\n{title:<18}{'Source':>9}{'Valid':>9}{'Rejected':>10}{'Duplicates':>12}")
    for table, r in result.items():
        print(f"{table:<18}{r.source:>9,}{r.valid:>9,}{r.rejected:>10,}{r.duplicates:>12,}")


def main() -> None:
    data = Path.cwd() / "data"
    parser = argparse.ArgumentParser(description="Run the medallion pipeline.")
    parser.add_argument("--format", choices=["parquet", "delta"], default="parquet")
    parser.add_argument("--incremental", action="store_true", help="load new batches only")
    parser.add_argument("--raw-path", default=str(data / "raw"))
    parser.add_argument("--lakehouse-path", default=str(data / "lakehouse"))
    args = parser.parse_args()
    if args.incremental and args.format != "delta":
        parser.error("--incremental needs --format delta")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)

    started = time.perf_counter()
    spark = create_spark_session(args.format)
    spark.sparkContext.setLogLevel("ERROR")
    try:
        lake = Lakehouse(
            spark, raw=args.raw_path, path=args.lakehouse_path, file_format=args.format
        )
        run(lake, args.incremental)
        print(f"Finished in {time.perf_counter() - started:.0f} s")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
