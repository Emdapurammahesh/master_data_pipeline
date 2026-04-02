"""
Module: transform_silver.py
Description: Batch enrichment from Bronze to Silver using Spark SQL.
Author: Mahesh Shetty
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, desc, row_number
from pyspark.sql.window import Window

def enrich_to_silver():
    # 1. Initialize Spark Session
    spark = SparkSession.builder \
        .appName("BronzeToSilverEnrichment") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # 2. Read from Bronze Landing Zone
    # Skill: Handling Parquet Data Lakes
    try:
        bronze_df = spark.read.parquet("data/lake/bronze/market_data")
    except Exception as e:
        print(f"⚠️ Bronze layer is empty. Run the producer/consumer first! Error: {e}")
        return

    # 3. Register as a Temp View for SQL power
    bronze_df.createOrReplaceTempView("bronze_events")

    # 4. Skill: Spark SQL Transformation & Deduplication
    # We use a Window function to keep only the latest price per timestamp
    silver_df = spark.sql("""
        WITH deduped_data AS (
            SELECT *,
            ROW_NUMBER() OVER(PARTITION BY ingestion_timestamp ORDER BY ingestion_timestamp DESC) as rn
            FROM bronze_events
        )
        SELECT 
            ingestion_timestamp,
            event_date,
            bitcoin_price,
            ethereum_price,
            ROUND(bitcoin_price / ethereum_price, 2) as btc_eth_ratio,
            'USD' as currency,
            metadata.source as data_source
        FROM deduped_data
        WHERE rn = 1 
        AND bitcoin_price > 0
    """)

    # 5. Save to Silver Layer (Cleaned & Modeled)
    # Skill: Overwrite mode for daily batch refreshes
    silver_path = "data/lake/silver/market_prices"
    silver_df.write.mode("overwrite").parquet(silver_path)

    print(f"✅ [SILVER UPDATE] Successfully processed {silver_df.count()} records to {silver_path}")
    silver_df.show(5)

if __name__ == "__main__":
    enrich_to_silver()