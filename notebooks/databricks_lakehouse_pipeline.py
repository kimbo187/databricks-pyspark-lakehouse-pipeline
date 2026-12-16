# Databricks notebook source
# MAGIC %md
# MAGIC # Lakehouse pipeline: Bronze, Silver, Gold
# MAGIC
# MAGIC This notebook runs the same tested code as the local pipeline, in `src/lakehouse`.
# MAGIC Open it from a Databricks Git folder and choose **Run all**. The data is synthetic.

# COMMAND ----------

import shutil
import sys
from pathlib import Path

project_root = Path.cwd().parent
if not (project_root / "src" / "lakehouse").exists():
    raise FileNotFoundError("Open this notebook from a Databricks Git folder of the repository.")
sys.path.append(str(project_root / "src"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Set up storage
# MAGIC Creates a Unity Catalog volume and copies the sample files to it.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("schema", "default", "Schema")

from lakehouse.config import LakehousePaths

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.lakehouse_demo")

volume = f"/Volumes/{catalog}/{schema}/lakehouse_demo"
paths = LakehousePaths(raw=f"{volume}/raw", lakehouse=f"{volume}/lakehouse")

Path(paths.raw).mkdir(parents=True, exist_ok=True)
for source in (project_root / "data" / "raw").glob("*.csv"):
    shutil.copyfile(source, f"{paths.raw}/{source.name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run the pipeline

# COMMAND ----------

from lakehouse.pipeline import print_summary, run_pipeline

bronze_counts, silver_results, gold_counts = run_pipeline(spark, paths, file_format="delta")
print_summary(silver_results, gold_counts)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create views for the queries in `sql/gold_kpi_queries.sql`

# COMMAND ----------

for table in gold_counts:
    spark.read.format("delta").load(f"{paths.gold}/{table}").createOrReplaceTempView(f"gold_{table}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT month, orders, revenue, mom_growth_pct FROM gold_monthly_revenue ORDER BY month

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT channel, orders, revenue, avg_order_value FROM gold_channel_performance ORDER BY revenue DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rejected orders and why

# COMMAND ----------

display(
    spark.read.format("delta")
    .load(f"{paths.quarantine}/orders")
    .groupBy("_reject_reason")
    .count()
)
