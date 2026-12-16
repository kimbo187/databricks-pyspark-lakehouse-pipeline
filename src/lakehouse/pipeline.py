"""Command line entry point: run Bronze, Silver and Gold in order.

python -m lakehouse.pipeline --format parquet
"""

import argparse
import logging
import time

from pyspark.sql import SparkSession

from lakehouse.bronze import run_bronze
from lakehouse.config import LakehousePaths, default_paths
from lakehouse.gold import run_gold
from lakehouse.silver import SilverResult, run_silver

logger = logging.getLogger(__name__)


def create_spark_session(file_format: str = "parquet") -> SparkSession:
    """Create a local session. On Databricks, use the ``spark`` session that already exists."""
    builder = (
        SparkSession.builder.appName("lakehouse-pipeline")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if file_format == "delta":
        from delta import configure_spark_with_delta_pip

        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        builder = configure_spark_with_delta_pip(builder)
    return builder.getOrCreate()


def run_pipeline(
    spark: SparkSession, paths: LakehousePaths, file_format: str = "parquet"
) -> tuple[dict[str, int], dict[str, SilverResult], dict[str, int]]:
    """Run all layers and return the row counts for Bronze, Silver and Gold."""
    bronze = run_bronze(spark, paths.raw, paths.bronze, file_format)
    silver = run_silver(spark, paths.bronze, paths.silver, paths.quarantine, file_format)
    gold = run_gold(spark, paths.silver, paths.gold, file_format)
    return bronze, silver, gold


def print_summary(silver: dict[str, SilverResult], gold: dict[str, int]) -> None:
    print(f"\n{'Table':<26}{'Bronze':>9}{'Silver':>9}{'Rejected':>10}{'Duplicates':>12}")
    for table, r in silver.items():
        print(f"{table:<26}{r.source:>9,}{r.valid:>9,}{r.rejected:>10,}{r.duplicates:>12,}")
    print(f"\n{'Gold table':<26}{'Rows':>9}")
    for table, rows in gold.items():
        print(f"{table:<26}{rows:>9,}")


def main() -> None:
    defaults = default_paths()
    parser = argparse.ArgumentParser(description="Run the medallion pipeline.")
    parser.add_argument("--format", choices=["parquet", "delta"], default="parquet")
    parser.add_argument("--raw-path", default=defaults.raw)
    parser.add_argument("--lakehouse-path", default=defaults.lakehouse)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)

    started = time.perf_counter()
    spark = create_spark_session(args.format)
    spark.sparkContext.setLogLevel("ERROR")
    try:
        paths = LakehousePaths(raw=args.raw_path, lakehouse=args.lakehouse_path)
        _, silver, gold = run_pipeline(spark, paths, args.format)
        print_summary(silver, gold)
        print(f"\nFinished in {time.perf_counter() - started:.0f} s")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
