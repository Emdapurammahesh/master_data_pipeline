# 🚀 Real-Time Financial Data Pipeline (Medallion Architecture)
**A Production-Grade Data Engineering project using Kafka, Spark, and Airflow.**

## 📌 Overview
This pipeline ingests real-time cryptocurrency market data, processes it via a distributed messaging layer, and organizes it into a **Medallion Architecture (Bronze/Silver/Gold)**.

## 🏗️ Architecture
* **Ingestion:** Python & CoinGecko API.
* **Stream Buffer:** Apache Kafka.
* **Processing:** PySpark Structured Streaming.
* **Storage:** Parquet (Columnar format).
* **Orchestration:** Apache Airflow.

## 📊 Data Layers
1. **Bronze (Raw):** Immutable raw JSON events.
2. **Silver (Filtered):** Deduplicated data with **Data Quality (DQ) Gates**.
3. **Gold (Analytics):** Business-ready metrics (Rolling averages, Volatility).

## 🚀 How to Run
1. Start Kafka/Zookeeper: `brew services start kafka`
2. Run Producer: `python3 src/producers/market_producer.py`
3. Run Consumer: `python3 src/consumers/market_consumer.py`
4. Run Transformations: `python3 src/consumers/transform_silver.py` & `transform_gold.py`
