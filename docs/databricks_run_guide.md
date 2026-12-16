# Run on Databricks

1. In Databricks, create a Git folder from `https://github.com/kimbo187/databricks-pyspark-lakehouse-pipeline`.
2. Create a Unity Catalog volume, for example `main.default.lakehouse_demo`.
3. Create a folder called `raw` in the volume and upload the four CSV files from `data/raw`.
4. Open `notebooks/databricks_lakehouse_pipeline.py` and attach it to a cluster with Databricks Runtime 15.4 LTS. Do not use serverless compute, because the pipeline caches DataFrames, which serverless does not support.
5. Set the `base_path` widget to your volume, for example `/Volumes/main/default/lakehouse_demo`.
6. Run all cells.

The notebook imports the code in `src/lakehouse`, so Databricks and the local pipeline use the same logic. The tables are written as Delta files in the volume, and the notebook creates temporary views for the queries in `sql/gold_kpi_queries.sql`.
