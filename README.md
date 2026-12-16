# Databricks PySpark Lakehouse Pipeline

[![CI](https://github.com/kimbo187/databricks-pyspark-lakehouse-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/kimbo187/databricks-pyspark-lakehouse-pipeline/actions/workflows/ci.yml)

A data pipeline in PySpark that turns raw e-commerce files into reliable tables for reporting. It follows the medallion architecture (Bronze, Silver, Gold), accounts for every source row and stops when the data does not add up.

It runs locally with Parquet or Delta Lake, and a notebook is included for Databricks. All data is synthetic.

## Architecture

```mermaid
flowchart LR
    CSV[4 CSV files] --> B[Bronze<br/>raw text and audit columns]
    B --> S[Silver<br/>typed, unique, validated]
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
- **Can be re-run safely.** The same input always gives the same result.

## Result on the sample data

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

The tables are written to `data/lakehouse`. For Delta Lake, install `".[delta]"` and run `lakehouse --format delta --lakehouse-path data/delta`.

To run on Databricks, see the [run guide](docs/databricks_run_guide.md).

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

The test suite covers the quality rules, the Silver and Gold logic and a full run on the sample data. It also runs every SQL query. GitHub Actions runs linting, the tests and the full pipeline with both Parquet and Delta Lake on every change.

## Project structure

```text
src/lakehouse/
  bronze.py      load the source files
  silver.py      clean, validate and quarantine
  gold.py        build the reporting tables
  quality.py     reusable data quality checks
  pipeline.py    run all layers from the command line
tests/           unit tests and end-to-end tests
notebooks/       Databricks notebook
sql/             KPI queries
docs/            architecture, data catalog and run guide
```

The design choices and limitations are described in [docs/architecture.md](docs/architecture.md).

## Contact

Kamal Tikabo: [LinkedIn](https://www.linkedin.com/in/kamal-tikabo-2a9150182) | [GitHub](https://github.com/kimbo187)
