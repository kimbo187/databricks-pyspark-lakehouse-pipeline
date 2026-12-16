# Run on Databricks

The pipeline runs on serverless compute, so it works in the free [Databricks Free Edition](https://www.databricks.com/learn/free-edition).

## Try it in a notebook

1. In Databricks, choose **Workspace**, then **Create** and **Git folder**.
2. Paste `https://github.com/kimbo187/databricks-pyspark-lakehouse-pipeline` and create the folder.
3. Open `notebooks/databricks_lakehouse_pipeline` in the folder and choose **Run all**.

The notebook creates the schema `workspace.lakehouse_dev`, copies the sample files to a volume and runs the pipeline. The first run loads everything. If you run it again, it finds no new batches.

To run the queries in `sql/gold_kpi_queries.sql`, open them in the SQL editor and select the schema first: `USE workspace.lakehouse_dev`.

## Set up automatic deployment

GitHub Actions deploys to Databricks after each merge to `main`, once the repository is connected to a workspace:

1. In Databricks, open **Settings**, **Developer** and **Access tokens**, and create a token.
2. On GitHub, open **Settings**, **Secrets and variables** and **Actions** in the repository.
3. Add a secret called `DATABRICKS_TOKEN` with the token.
4. Add a variable called `DATABRICKS_HOST` with the workspace address, such as `https://dbc-1234.cloud.databricks.com`.

The next merge deploys the job `lakehouse-pipeline` and runs it. After that, it runs every morning at 05:17. Until the variable is set, the deployment step is skipped.

The token belongs to a person, which is acceptable in a demo. In a company, the deployment should use a service principal.
