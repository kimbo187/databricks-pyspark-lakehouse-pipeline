# Databricks PySpark Lakehouse Pipeline

[![CI/CD](https://github.com/kimbo187/databricks-pyspark-lakehouse-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/kimbo187/databricks-pyspark-lakehouse-pipeline/actions/workflows/ci.yml)

A data pipeline in PySpark that turns raw e-commerce files into reliable tables for reporting. It follows the medallion architecture (Bronze, Silver, Gold), accounts for every source row and stops when the data does not add up.

It runs locally and on Databricks, where GitHub Actions tests and deploys it as a scheduled job. All data is synthetic.

## Architecture

```mermaid
flowchart LR
    CSV[CSV files<br/>full load and daily batches] --> B[Bronze<br/>raw text and audit columns]
    B -- MERGE --> S[Silver<br/>typed, unique, validated]
    B --> Q[Quarantine<br/>rejected rows with a reason]
    S --> G[Gold<br/>7 reporting tables]
    G --> K[SQL KPIs]
```

## What it does

- **Accounts for every row.** The run stops unless source rows = valid + rejected + duplicates.
- **Keeps rejected rows.** They are stored in quarantine with a reason, such as `invalid_order_date`.
- **Checks references.** Every order has a customer, and every order line has an order and a product.
- **Detects schema changes.** A missing, renamed or extra column in a source file stops the run.
- **Reconciles the results.** All revenue tables in Gold must add up to the same total.
- **Loads only what is new.** New batches are merged into Silver with Delta `MERGE`.
- **Can be re-run safely.** A failed batch can be loaded again without duplicates, and an old batch never overwrites newer data.
- **Deploys itself.** A merge to `main` is tested, deployed to Databricks and run.

## Result of the full load

| Table | Source rows | Valid | Rejected | Duplicates |
| --- | ---: | ---: | ---: | ---: |
| customers | 504 | 500 | 0 | 4 |
| products | 52 | 50 | 2 | 0 |
| orders | 5,020 | 4,905 | 95 | 20 |
| order_items | 8,909 | 8,697 | 212 | 0 |

Some figures from the Gold tables, January 2024 to May 2026:

| Measure | Value |
| --- | ---: |
| Revenue from completed orders | 11,266,731 |
| Completed orders | 2,910 |
| Average order value | 3,872 |
| Web channel share of revenue | 46% |
| Revenue from the top third of customers | 59% |
| Highest return rate (Audio) | 22.9% |

## Run it

You need Python 3.10 to 3.12 and Java 17.

```bash
git clone https://github.com/kimbo187/databricks-pyspark-lakehouse-pipeline.git
cd databricks-pyspark-lakehouse-pipeline
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

lakehouse        # run the pipeline
pytest           # run the tests
```

The tables are written to `data/lakehouse`. To load new batches with Delta Lake:

```bash
pip install -e ".[dev,delta]"
lakehouse --format delta --incremental --lakehouse-path data/delta
```

The first run loads everything. Later runs only load new folders in `data/raw/incremental`.

To run on Databricks or set up the deployment, see the [run guide](docs/databricks_run_guide.md).

## Gold tables

| Table | One row per | Answers |
| --- | --- | --- |
| `sales_fact` | order line | The base for all analysis |
| `daily_sales` | day | How are sales developing day by day? |
| `monthly_revenue` | month | How fast is revenue growing? |
| `product_performance` | product | Which products bring in the most? |
| `customer_lifetime_value` | customer | Who are the most valuable customers? |
| `returns_analysis` | category | Where are returns highest? |
| `channel_performance` | channel | Which channels sell best? |

Columns and types are listed in the [data catalog](docs/data_catalog.yaml), and a test checks that it matches the tables. Example queries are in [`sql/gold_kpi_queries.sql`](sql/gold_kpi_queries.sql).

## Tests

The test suite covers the quality rules, the Silver and Gold logic, full runs and incremental loads, including a batch that fails halfway. It also runs every SQL query. GitHub Actions runs linting, the tests and the pipeline with both Parquet and Delta Lake on every change. The Delta tests are skipped locally unless you set `LAKEHOUSE_TEST_DELTA=1`.

## Project structure

```text
src/lakehouse/
  bronze.py      load the source files
  silver.py      clean, validate and quarantine
  gold.py        build the reporting tables
  incremental.py merge new batches
  storage.py     read and write files or catalog tables
  quality.py     reusable data quality checks
  pipeline.py    run all layers from the command line
tests/           unit tests and end-to-end tests
notebooks/       Databricks notebook
sql/             KPI queries
docs/            architecture, data catalog and run guide
databricks.yml   the job, its schedule and the dev and prod targets
```

The design choices and limitations are described in [docs/architecture.md](docs/architecture.md).

## Contact

Kamal Tikabo: [LinkedIn](https://www.linkedin.com/in/kamal-tikabo-2a9150182) | [GitHub](https://github.com/kimbo187)
