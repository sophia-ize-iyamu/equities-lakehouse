# Equities Lakehouse — PySpark ETL on Databricks

A medallion (bronze → silver → gold) data pipeline over US equities market data, built in PySpark on
Databricks. It ingests raw daily price/volume history, cleans and conforms it, and produces
analytics-ready tables with returns, moving averages, and realized volatility, tuned for scale.

Built as honest, hands-on evidence of the data-engineering stack these contracts ask for. Nothing
goes on the resume until it actually runs.

## What it demonstrates (maps to the Senior Azure Data Engineer role)
| Required skill | Where it shows up |
| --- | --- |
| **Databricks** | The whole pipeline runs on Databricks (Community Edition is enough) |
| **PySpark** | Every transform is PySpark (DataFrame API + window functions) |
| **Data Pipelines (ETL/ELT)** | Bronze (ingest) → Silver (conform) → Gold (serve) |
| **SQL** | The gold layer is registered and queried with Spark SQL |
| **Data processing / scale** | Hundreds of thousands to millions of rows, multi-year, multi-ticker |
| **Performance optimization** | Partitioning, caching, `OPTIMIZE` + Z-order, broadcast joins |
| **Azure Data Factory / ADLS / Synapse** | Phase 2 below: orchestrate + store on Azure |
| **CI/CD, DevOps** | Phase 2 below: GitHub Actions to lint/test and deploy notebooks |

## Architecture (medallion)
- **Bronze** — raw OHLCV exactly as ingested, append-only, partitioned by year.
- **Silver** — typed, de-duplicated, null-handled; one clean row per (ticker, date).
- **Gold** — analytics: daily returns, 20/50/200-day moving averages, 20-day annualized volatility,
  plus a Spark SQL layer for querying.

## Setup (free, ~15 minutes)
1. Create a free **Databricks Free Edition** account at https://www.databricks.com/try-databricks
   Choose the "Free forever / Personal" path (for students and personal projects), not "Work" (that
   is a time-limited enterprise trial). No card, no expiry. This is the tier formerly called
   Community Edition.
2. Start the default cluster.
3. In the workspace, import each file under `notebooks/` (Workspace ▸ Import ▸ File). They are saved
   in Databricks notebook-source format, so they import as runnable notebooks.
4. Run them in order: `01_bronze_ingest` → `02_silver_transform` → `03_gold_analytics`.
5. Note the row counts and any runtime numbers the notebooks print — you'll use them on the resume.

## Phase 2 — adds the Azure must-haves (do after Phase 1 runs)
- Move storage to **ADLS Gen2**; read/write from Databricks against it.
- Orchestrate the three stages with an **Azure Data Factory** pipeline (Azure free tier / $200 credit).
- Optionally serve gold through **Synapse** serverless SQL.
- **CI/CD:** a GitHub Actions workflow that lints, runs a tiny PySpark unit test, and deploys the
  notebooks via the Databricks CLI.

## Resume line (fill in real numbers once you've run it)
> Built a medallion ETL pipeline in PySpark on Databricks (Unity Catalog) over 125,800 rows of US
> equities data across ~50 tickers, bronze → silver → gold Delta tables, with a Spark SQL analytics
> layer (returns, 20/50/200-day moving averages, annualized volatility) and performance tuning
> (year partitioning, Z-ordering, broadcast joins).
