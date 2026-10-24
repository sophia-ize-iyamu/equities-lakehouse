# Equities Lakehouse: PySpark ETL on Databricks

![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4?logo=delta&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)

A medallion (bronze, silver, gold) data pipeline in PySpark on Databricks, for US equities market data. In the bronze notebook, 10 years of daily prices and volumes for 50 large-cap stocks are pulled with yfinance. Silver cleans and conforms them, and gold adds returns, moving averages and realized volatility for querying with Spark SQL.

## Pipeline

```mermaid
flowchart LR
    RAW[(Raw daily OHLCV)] --> B["Bronze<br/>ingest, append-only<br/>partitioned by year"]
    B --> S["Silver<br/>typed, de-duplicated<br/>one row per ticker and date"]
    S --> G["Gold<br/>returns, moving averages,<br/>annualized volatility"]
    G --> SQL["Spark SQL<br/>analytics layer"]
```

## Skills

| Skill | In this project |
|-------|-----------------|
| **Databricks** | 3 notebooks written for Databricks; Free Edition is enough |
| **PySpark** | Every transform uses the DataFrame API and window functions |
| **Data pipelines (ETL/ELT)** | Bronze (ingest), silver (conform), gold (serve) |
| **SQL** | The gold table is registered and queried with Spark SQL |
| **Data volume** | 50 tickers over 10 years (2015 to 2024), about 125,000 daily rows. More tickers need no code changes |
| **Performance** | Year partitions, Delta `OPTIMIZE` with Z-order on ticker, and a broadcast join |

## Architecture (medallion)

- **Bronze:** raw OHLCV exactly as ingested, append-only, partitioned by year.
- **Silver:** typed, de-duplicated and null-handled, with one clean row per ticker and date.
- **Gold:** daily returns, 20, 50 and 200-day moving averages, and 20-day annualized volatility, plus a Spark SQL layer for querying.

## Setup (free, about 15 minutes)

1. Create a free **Databricks** account at https://www.databricks.com/try-databricks. Choose the "Free forever / Personal" path for students and personal projects, not "Work", which is a time-limited enterprise trial. It needs no card and doesn't expire. This tier was formerly called Community Edition.
2. Start the default cluster.
3. In the workspace, import each file under `notebooks/` (Workspace, then Import, then File). They're saved in Databricks notebook-source format, so they import as runnable notebooks.
4. Run them in order: `01_bronze_ingest`, `02_silver_transform`, `03_gold_analytics`. Each one prints its row counts.

## Next steps

- Move storage to **ADLS Gen2**, read and written from Databricks.
- Orchestrate the 3 stages with an **Azure Data Factory** pipeline.
- Serve the gold table through **Synapse** serverless SQL.
- Add CI/CD in **GitHub Actions**: linting, a small PySpark unit test, and notebook deployment with the Databricks CLI.
