# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold — analytics, Spark SQL, and performance tuning
# MAGIC Reads the silver table, computes returns / moving averages / volatility with window functions,
# MAGIC writes a gold table, queries it with Spark SQL, and optimizes it.

# COMMAND ----------
from pyspark.sql import functions as F, Window as W

SCHEMA = "equities_lakehouse"
SILVER = f"{SCHEMA}.silver_prices"
GOLD = f"{SCHEMA}.gold_daily_metrics"

# COMMAND ----------
silver = spark.table(SILVER)   # serverless caches automatically; .cache() (PERSIST) is unsupported there

w = W.partitionBy("ticker").orderBy("date")

gold = (
    silver
    .withColumn("prev_adj_close", F.lag("adj_close").over(w))
    .withColumn("daily_return", (F.col("adj_close") / F.col("prev_adj_close")) - 1)
    .withColumn("ma_20", F.avg("adj_close").over(w.rowsBetween(-19, 0)))
    .withColumn("ma_50", F.avg("adj_close").over(w.rowsBetween(-49, 0)))
    .withColumn("ma_200", F.avg("adj_close").over(w.rowsBetween(-199, 0)))
    .withColumn("vol_20d_annualized",
                F.stddev("daily_return").over(w.rowsBetween(-19, 0)) * F.sqrt(F.lit(252.0)))
    .withColumn("year", F.year("date"))
)

# COMMAND ----------
(gold.write.format("delta").mode("overwrite")
    .partitionBy("year")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD))

print(f"gold written -> {GOLD}")

# COMMAND ----------
# MAGIC %md ### Spark SQL — the 15 most volatile names on the latest date

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT ticker,
# MAGIC        round(vol_20d_annualized, 3) AS annualized_vol_20d,
# MAGIC        round(daily_return, 4)       AS last_return,
# MAGIC        round(ma_50, 2)              AS ma_50
# MAGIC FROM equities_lakehouse.gold_daily_metrics
# MAGIC WHERE date = (SELECT max(date) FROM equities_lakehouse.gold_daily_metrics)
# MAGIC ORDER BY annualized_vol_20d DESC
# MAGIC LIMIT 15;

# COMMAND ----------
# MAGIC %md ### Performance tuning — compact files and cluster the gold table by ticker
# MAGIC (Clustering by the most-filtered column lets ticker queries skip irrelevant files.)

# COMMAND ----------
# ZORDER works on partitioned Delta; if your workspace prefers liquid clustering, the OPTIMIZE alone
# still compacts small files.
try:
    spark.sql(f"OPTIMIZE {GOLD} ZORDER BY (ticker)")
except Exception as e:
    print("ZORDER not applied, running plain OPTIMIZE:", e)
    spark.sql(f"OPTIMIZE {GOLD}")

# COMMAND ----------
# MAGIC %md ### Broadcast join example — attach a small sector lookup to the large gold table

# COMMAND ----------
from pyspark.sql import functions as F

sectors = spark.createDataFrame(
    [("AAPL", "Tech"), ("MSFT", "Tech"), ("JPM", "Financials"), ("XOM", "Energy"), ("JNJ", "Health")],
    ["ticker", "sector"],
)

gold_tbl = spark.table(GOLD)
joined = gold_tbl.join(F.broadcast(sectors), "ticker", "left")   # broadcast the small side
(joined.groupBy("sector")
    .agg(F.avg("vol_20d_annualized").alias("avg_vol"))
    .orderBy(F.desc("avg_vol"))
    .show())
