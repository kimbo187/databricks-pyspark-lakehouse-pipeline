# Databricks notebook source
# MAGIC %md
# MAGIC # Lakehouse pipeline: Bronze, Silver, Gold
# MAGIC
# MAGIC This notebook runs the same tested code as the local pipeline, in `src/lakehouse`.
# MAGIC Open it from a Databricks Git folder so that the package is available.
# MAGIC The data is synthetic.

# COMMAND ----------

import sys
from pathlib import Path

sys.path.append(str(Path.cwd().parent / "src"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration
# MAGIC Create a Unity Catalog volume and upload the files in `data/raw` to its `raw` folder.

# COMMAND ----------

dbutils.widgets.text("base_path", "/Volumes/main/default/lakehouse_demo", "Base path")

from lakehouse.config import LakehousePaths

base_path = dbutils.widgets.get("base_path").rstrip("/")
paths = LakehousePaths(raw=f"{base_path}/raw", lakehouse=f"{base_path}/lakehouse")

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
