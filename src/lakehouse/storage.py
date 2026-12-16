"""Where the tables live, and how they are read, replaced and merged.

The pipeline only talks to ``Lakehouse``. The same code can therefore use files on a
laptop and Unity Catalog tables on Databricks.
"""

from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

BATCH_ID = "_batch_id"


@dataclass(frozen=True)
class Lakehouse:
    """Set ``path`` to store tables as files, or ``schema`` to use catalog tables.

    ``schema`` is the full name, for example ``workspace.lakehouse``. Catalog tables are
    named ``<layer>_<table>``, for example ``workspace.lakehouse.gold_daily_sales``.
    """

    spark: SparkSession
    raw: str
    path: str | None = None
    schema: str | None = None
    file_format: str = "parquet"

    def __post_init__(self) -> None:
        if (self.path is None) == (self.schema is None):
            raise ValueError("Set either path or schema")
        if self.schema and self.file_format != "delta":
            raise ValueError("Catalog tables must use the delta format")

    def _location(self, layer: str, table: str) -> str:
        return f"{self.schema}.{layer}_{table}" if self.schema else f"{self.path}/{layer}/{table}"

    def read(self, layer: str, table: str) -> DataFrame:
        location = self._location(layer, table)
        if self.schema:
            return self.spark.table(location)
        return self.spark.read.format(self.file_format).load(location)

    def exists(self, layer: str, table: str) -> bool:
        location = self._location(layer, table)
        if self.schema:
            return self.spark.catalog.tableExists(location)
        return Path(location).exists()

    def _save(self, writer, layer: str, table: str) -> None:
        location = self._location(layer, table)
        if self.schema:
            writer.saveAsTable(location)
        else:
            writer.save(location)

    def replace(self, df: DataFrame, layer: str, table: str) -> None:
        """Replace the whole table."""
        writer = df.write.mode("overwrite").format(self.file_format)
        if self.file_format == "delta":
            writer = writer.option("overwriteSchema", "true")
        self._save(writer, layer, table)

    def replace_batch(self, df: DataFrame, layer: str, table: str, batch_id: str) -> None:
        """Replace only the rows of one batch, so that a batch can be loaded again."""
        writer = df.write.mode("overwrite").format("delta")
        self._save(writer.option("replaceWhere", f"{BATCH_ID} = '{batch_id}'"), layer, table)

    def merge(self, df: DataFrame, layer: str, table: str, key: str) -> None:
        """Update rows that exist and insert the rest.

        Rows from an older batch never overwrite rows from a newer one.
        """
        target = self._location(layer, table)
        if not self.schema:
            target = f"delta.`{target}`"
        view = f"_merge_{layer}_{table}"
        df.createOrReplaceTempView(view)
        self.spark.sql(
            f"""
            MERGE INTO {target} AS target
            USING {view} AS source
            ON target.{key} = source.{key}
            WHEN MATCHED AND source.{BATCH_ID} >= target.{BATCH_ID} THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )


def with_batch_id(df: DataFrame, batch_id: str) -> DataFrame:
    return df.withColumn(BATCH_ID, F.lit(batch_id))
