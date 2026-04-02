"""
Module: market_consumer.py
Description: Spark Structured Streaming - Kafka to Bronze Parquet.
Author: Mahesh Shetty
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
import os

def run_spark_streaming():
    # 1. Initialize Spark Session with Kafka Connector
    # Using Spark 3.5.0 for maximum stability
    spark = SparkSession.builder \
        .appName("MarketStreamingConsumer") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # 2. Define the Schema (Strict Schema Enforcement)
    schema = StructType([
        StructField("ingestion_timestamp", LongType(), True),
        StructField("event_date", StringType(), True),
        StructField("bitcoin_price", DoubleType(), True),
        StructField("ethereum_price", DoubleType(), True),
        StructField("metadata", StructType([
            StructField("source", StringType(), True),
            StructField("schema_version", StringType(), True)
        ]), True)
    ])

    # 3. Read Stream from Kafka
    raw_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "market_data") \
        .option("startingOffsets", "latest") \
        .load()

    # 4. Deserialize JSON and flatten
    transformed_df = raw_df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*")

    # 5. Sink: Write to Bronze Lake in Parquet Format
    # This simulates landing data into Azure Data Lake Storage (ADLS)
    query = transformed_df.writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", "data/lake/bronze/market_data") \
        .option("checkpointLocation", "data/checkpoint/bronze_lake") \
        .trigger(processingTime='10 seconds') \
        .start()

    print("🔥 Spark Streaming is LIVE. Monitoring 'market_data' topic...")
    query.awaitTermination()

if __name__ == "__main__":
    run_spark_streaming()