# Databricks notebook source
# MAGIC %md
# MAGIC # Lakehouse pipeline: Bronze, Silver, Gold
# MAGIC
# MAGIC The first run loads everything. Later runs only load new batches and merge them into Silver.
# MAGIC The code is in `src/lakehouse` and is the same as in the local pipeline. The data is synthetic.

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
# MAGIC Creates a schema for the tables and a volume for the source files.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("schema", "lakehouse_dev", "Schema")

schema = f"{dbutils.widgets.get('catalog')}.{dbutils.widgets.get('schema')}"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {schema}.source_files")

raw = f"/Volumes/{schema.replace('.', '/')}/source_files"
for source in (project_root / "data" / "raw").rglob("*.csv"):
    target = Path(raw) / source.relative_to(project_root / "data" / "raw")
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run the pipeline

# COMMAND ----------

from lakehouse.pipeline import run
from lakehouse.storage import Lakehouse

lake = Lakehouse(spark, raw=raw, schema=schema, file_format="delta")
run(lake, incremental=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Results
# MAGIC More queries are in `sql/gold_kpi_queries.sql`.

# COMMAND ----------

display(
    lake.read("gold", "monthly_revenue")
    .select("month", "orders", "revenue", "mom_growth_pct")
    .orderBy("month")
)

# COMMAND ----------

display(lake.read("gold", "channel_performance").orderBy("revenue", ascending=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rejected orders per batch

# COMMAND ----------

display(
    lake.read("quarantine", "orders")
    .groupBy("_batch_id", "_reject_reason")
    .count()
    .orderBy("_batch_id", "_reject_reason")
)
