"""
Module: transform_silver.py
Description: Silver Layer - Data Cleaning, Deduplication, and Quality Checks.
Author: Mahesh Shetty
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round, row_number, current_timestamp, lit
from pyspark.sql.window import Window
import os

def enrich_to_silver():
    # 1. Initialize Spark Session
    spark = SparkSession.builder \
        .appName("BronzeToSilver_Enrichment") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # 2. Path Configuration
    bronze_path = "data/lake/bronze/market_data"
    silver_output_path = "data/lake/silver/market_prices"
    
    if not os.path.exists(bronze_path):
        print(f"⚠️  ERROR: Bronze path {bronze_path} not found. Run the producer/consumer first!")
        return

    # 3. Read from Bronze
    try:
        bronze_df = spark.read.parquet(bronze_path)
    except Exception as e:
        print(f"⚠️  Failed to read Bronze data: {e}")
        return

    # 4. Logic: Deduplication & Transformation
    # We use a Window function to handle potential duplicate events from Kafka
    window_spec = Window.partitionBy("ingestion_timestamp").orderBy(col("ingestion_timestamp").desc())

    transformed_df = bronze_df.withColumn("row_num", row_number().over(window_spec)) \
        .filter(col("row_num") == 1) \
        .drop("row_num") \
        .withColumn("btc_eth_ratio", round(col("bitcoin_price") / col("ethereum_price"), 4)) \
        .withColumn("data_source", col("metadata.source")) \
        .withColumn("processed_at", current_timestamp())

    # 5. Logic: Data Quality (DQ) Gate
    # Skill: Defensive Engineering - Filtering out outliers or bad API responses
    # Bitcoin hasn't been below $1000 in years, and isn't $1M yet. 
    MIN_PRICE_THRESHOLD = 1000.0
    MAX_PRICE_THRESHOLD = 250000.0

    silver_df = transformed_df.filter(
        (col("bitcoin_price") > MIN_PRICE_THRESHOLD) & 
        (col("bitcoin_price") < MAX_PRICE_THRESHOLD) &
        (col("bitcoin_price").isNotNull())
    )

    # Calculate how many records we dropped for the logs
    total_raw = transformed_df.count()
    clean_count = silver_df.count()
    dropped = total_raw - clean_count

    # 6. Sink: Save to Silver (Parquet)
    silver_df.write.mode("overwrite").parquet(silver_output_path)

    print("-" * 50)
    print(f"✅ [SILVER UPDATE COMPLETE]")
    print(f"📊 Total Records Processed: {total_raw}")
    print(f"🛡️  Records Passing DQ Gate: {clean_count}")
    if dropped > 0:
        print(f"⚠️  DQ ALERT: Dropped {dropped} invalid records.")
    print(f"📁 Saved to: {silver_output_path}")
    print("-" * 50)

    # Show a snippet for verification
    silver_df.select("event_date", "bitcoin_price", "btc_eth_ratio", "data_source").show(5)

if __name__ == "__main__":
    enrich_to_silver()