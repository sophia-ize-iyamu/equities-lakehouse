# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver — conform & clean
# MAGIC Reads the bronze table, de-duplicates, drops bad rows, types the columns, adds a derived field.
# MAGIC Output: one trustworthy row per (ticker, date).

# COMMAND ----------
from pyspark.sql import functions as F, Window as W

SCHEMA = "equities_lakehouse"
BRONZE = f"{SCHEMA}.bronze_prices"
SILVER = f"{SCHEMA}.silver_prices"

# COMMAND ----------
bronze = spark.table(BRONZE)

# De-dup: if the same (ticker, date) was ingested more than once, keep the most recent ingest.
w_latest = W.partitionBy("ticker", "date").orderBy(F.col("ingested_at").desc())

silver = (
    bronze
    .withColumn("_rn", F.row_number().over(w_latest)).filter("_rn = 1").drop("_rn", "ingested_at")
    # data quality: prices present and positive, volume present
    .filter(
        F.col("close").isNotNull() & (F.col("close") > 0)
        & F.col("adj_close").isNotNull() & (F.col("adj_close") > 0)
        & F.col("volume").isNotNull() & (F.col("volume") >= 0)
    )
    .withColumn("date", F.to_date("date"))
    .withColumn("dollar_volume", F.round(F.col("close") * F.col("volume"), 2))
    .withColumn("year", F.year("date"))
)

# COMMAND ----------
# MAGIC %md Quick data-quality read: row count, and the thinnest-history tickers (spot ingestion gaps).

# COMMAND ----------
print(f"silver rows: {silver.count():,}")
silver.groupBy("ticker").count().orderBy("count").show(5)

# COMMAND ----------
(silver.write.format("delta").mode("overwrite")
    .partitionBy("year")
    .option("overwriteSchema", "true")
    .saveAsTable(SILVER))

print(f"silver written -> {SILVER}")
