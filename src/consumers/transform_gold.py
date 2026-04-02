"""
Module: transform_gold.py
Description: Gold Layer - Aggregations for Business Intelligence (Power BI/Tableau).
Author: Mahesh Shetty
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, max, min, window

def create_gold_metrics():
    spark = SparkSession.builder.appName("SilverToGold_Analytics").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # 1. Read from the Cleaned Silver Layer
    silver_df = spark.read.parquet("data/lake/silver/market_prices")

    # 2. Skill: Time-Series Aggregation
    # We group by event_date to get daily summaries for the "Executive Dashboard"
    gold_df = silver_df.groupBy("event_date").agg(
        avg("bitcoin_price").alias("avg_btc_price"),
        max("bitcoin_price").alias("max_btc_price"),
        min("bitcoin_price").alias("min_btc_price"),
        avg("btc_eth_ratio").alias("avg_market_ratio")
    ).orderBy("event_date")

    # 3. Save to Gold Layer (The Reporting Zone)
    gold_path = "data/lake/gold/daily_market_summary"
    gold_df.write.mode("overwrite").parquet(gold_path)

    print(f"🏆 [GOLD UPDATE] Business metrics calculated and saved to {gold_path}")
    gold_df.show()

if __name__ == "__main__":
    create_gold_metrics()