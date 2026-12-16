# Run on Databricks

The pipeline runs on serverless compute, so it works in the free [Databricks Free Edition](https://www.databricks.com/learn/free-edition).

1. In Databricks, choose **Workspace**, then **Create** and **Git folder**.
2. Paste `https://github.com/kimbo187/databricks-pyspark-lakehouse-pipeline` and create the folder.
3. Open `notebooks/databricks_lakehouse_pipeline` in the folder.
4. Choose **Run all**.

The notebook creates a Unity Catalog volume called `lakehouse_demo`, copies the sample files to it and runs all layers. The tables are written as Delta files in the volume. The notebook also creates temporary views for the queries in `sql/gold_kpi_queries.sql`.

By default, the volume is created in the catalog `workspace` and the schema `default`. Change the widgets at the top of the notebook to use another location.
