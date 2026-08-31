# Equities Lakehouse: PySpark ETL on Databricks

![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4?logo=delta&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)

A medallion (bronze, silver, gold) data pipeline over US equities market data, built in PySpark on
Databricks. It ingests raw daily price and volume history, cleans and conforms it, and produces
analytics-ready tables with returns, moving averages, and realized volatility, tuned for scale.

Built as honest, hands-on evidence of the data-engineering stack these roles ask for. Nothing goes
on a resume until it actually runs.

## Pipeline

```mermaid
flowchart LR
    RAW[(Raw daily OHLCV)] --> B["Bronze<br/>ingest, append-only<br/>partitioned by year"]
    B --> S["Silver<br/>typed, de-duplicated<br/>one row per ticker and date"]
    S --> G["Gold<br/>returns, moving averages,<br/>annualized volatility"]
    G --> SQL["Spark SQL<br/>analytics layer"]
```

## What it demonstrates

| Skill | Where it shows up |
|-------|-------------------|
| **Databricks** | The whole pipeline runs on Databricks (Free Edition is enough) |
| **PySpark** | Every transform is PySpark (DataFrame API and window functions) |
| **Data pipelines (ETL/ELT)** | Bronze (ingest), Silver (conform), Gold (serve) |
| **SQL** | The gold layer is registered and queried with Spark SQL |
| **Processing at scale** | Hundreds of thousands to millions of rows, multi-year, multi-ticker |
| **Performance optimization** | Partitioning, caching, `OPTIMIZE` and Z-order, broadcast joins |
| **Azure Data Factory, ADLS, Synapse** | Phase 2 below: orchestrate and store on Azure |
| **CI/CD, DevOps** | Phase 2 below: GitHub Actions to lint, test, and deploy notebooks |

## Architecture (medallion)

- **Bronze:** raw OHLCV exactly as ingested, append-only, partitioned by year.
- **Silver:** typed, de-duplicated, and null-handled, with one clean row per ticker and date.
- **Gold:** analytics tables (daily returns, 20, 50, and 200-day moving averages, and 20-day
  annualized volatility), plus a Spark SQL layer for querying.

## Setup (free, about 15 minutes)

1. Create a free **Databricks** account at https://www.databricks.com/try-databricks. Choose the
   "Free forever / Personal" path (for students and personal projects), not "Work" (a time-limited
   enterprise trial). No card, no expiry. This is the tier formerly called Community Edition.
2. Start the default cluster.
3. In the workspace, import each file under `notebooks/` (Workspace, then Import, then File). They
   are saved in Databricks notebook-source format, so they import as runnable notebooks.
4. Run them in order: `01_bronze_ingest`, `02_silver_transform`, `03_gold_analytics`.
5. Note the row counts and any runtime numbers the notebooks print.

## Phase 2 (the Azure additions, after Phase 1 runs)

- Move storage to **ADLS Gen2**, and read and write from Databricks against it.
- Orchestrate the three stages with an **Azure Data Factory** pipeline (Azure free tier or the $200 credit).
- Optionally serve the gold layer through **Synapse** serverless SQL.
- **CI/CD:** a GitHub Actions workflow that lints, runs a small PySpark unit test, and deploys the
  notebooks via the Databricks CLI.
