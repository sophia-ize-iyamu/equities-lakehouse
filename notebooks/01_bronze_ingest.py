# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze:ingest raw US equities OHLCV
# MAGIC Pulls daily price/volume history for a ticker universe via yfinance and lands it as a raw Delta
# MAGIC **table** (Unity Catalog), partitioned by year. This is the "extract + land raw" stage.

# COMMAND ----------
# MAGIC %pip install yfinance --quiet

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
import time
import pandas as pd
import yfinance as yf
from pyspark.sql import functions as F, types as T

SCHEMA = "equities_lakehouse"
BRONZE = f"{SCHEMA}.bronze_prices"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")

START, END = "2015-01-01", "2025-01-01"
# about 50 large-caps to start. Add more tickers for more scale; the pipeline is unchanged.
TICKERS = [
    "AAPL", "MSFT", "AMZN", "GOOGL", "GOOG", "META", "NVDA", "TSLA", "BRK-B", "JPM",
    "V", "JNJ", "WMT", "PG", "MA", "HD", "XOM", "CVX", "ABBV", "PFE",
    "KO", "PEP", "BAC", "COST", "AVGO", "MRK", "LLY", "TMO", "ORCL", "ACN",
    "MCD", "CSCO", "ADBE", "NKE", "CRM", "ABT", "DHR", "TXN", "LIN", "NEE",
    "PM", "UNH", "INTC", "QCOM", "IBM", "GE", "CAT", "GS", "AMD", "BA",
]

# COMMAND ----------
# MAGIC %md Pull each ticker (robust to individual failures), tag with its symbol, stack into one long frame.

# COMMAND ----------
def pull_one(sym: str):
    try:
        df = yf.download(sym, start=START, end=END, auto_adjust=False, progress=False, threads=False)
        if df is None or len(df) == 0:
            return None
        # Recent yfinance can return MultiIndex columns even for one ticker; flatten to the field name.
        df.columns = [c[0] if isinstance(c, tuple) else c for c in df.columns]
        df = df.reset_index()
        df.columns = [str(c).lower().replace(" ", "_") for c in df.columns]
        if "adj_close" not in df.columns:      # some yfinance versions drop it
            df["adj_close"] = df["close"]
        df["ticker"] = sym
        return df[["date", "ticker", "open", "high", "low", "close", "adj_close", "volume"]]
    except Exception as e:
        print(f"skip {sym}: {e}")
        return None

frames = []
for s in TICKERS:
    d = pull_one(s)
    if d is not None:
        frames.append(d)
    time.sleep(0.2)   # be gentle on the API

pdf = pd.concat(frames, ignore_index=True)
print(f"pulled {len(pdf):,} rows across {pdf['ticker'].nunique()} tickers")

# COMMAND ----------
schema = T.StructType([
    T.StructField("date", T.TimestampType()),
    T.StructField("ticker", T.StringType()),
    T.StructField("open", T.DoubleType()),
    T.StructField("high", T.DoubleType()),
    T.StructField("low", T.DoubleType()),
    T.StructField("close", T.DoubleType()),
    T.StructField("adj_close", T.DoubleType()),
    T.StructField("volume", T.DoubleType()),
])

bronze = (
    spark.createDataFrame(pdf, schema=schema)
    .withColumn("ingested_at", F.current_timestamp())
    .withColumn("year", F.year("date"))
)

# COMMAND ----------
(bronze.write.format("delta").mode("overwrite")
    .partitionBy("year")
    .option("overwriteSchema", "true")
    .saveAsTable(BRONZE))

print(f"bronze written: {spark.table(BRONZE).count():,} rows -> {BRONZE}")
