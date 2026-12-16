"""Read and write helpers shared by all layers."""

from pyspark.sql import DataFrame, SparkSession


def read_table(spark: SparkSession, path: str, file_format: str) -> DataFrame:
    return spark.read.format(file_format).load(path)


def write_table(df: DataFrame, path: str, file_format: str) -> None:
    """Replace the table, so that re-running the pipeline never duplicates data."""
    writer = df.write.mode("overwrite").format(file_format)
    if file_format == "delta":
        writer = writer.option("overwriteSchema", "true")
    writer.save(path)
