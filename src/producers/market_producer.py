"""
Module: market_producer.py
Description: Real-time API Extraction and Kafka Ingestion Engine.
Author: Mahesh Shetty
"""

import requests
import json
import time
import logging
from confluent_kafka import Producer

# Production Logging Configuration
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class MarketProducer:
    def __init__(self):
        self.url = "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin,ethereum&vs_currencies=usd"
        self.kafka_config = {
            'bootstrap.servers': 'localhost:9092',
            'client.id': 'market_data_producer'
        }
        try:
            self.producer = Producer(self.kafka_config)
        except Exception as e:
            logger.error(f"Kafka Connection Failed: {e}")

    def delivery_report(self, err, msg):
        """Callback to confirm data reached the Kafka Broker"""
        if err is not None:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.info(f"Topic: {msg.topic()} | Partition: {msg.partition()} | Status: Delivered")

    def stream_market_data(self):
        """Fetches API data and produces to Kafka topic 'market_data'"""
        try:
            response = requests.get(self.url, timeout=10)
            data = response.json()
            
            # Enriching with Ingestion Metadata (DE Best Practice)
            payload = {
                "ingestion_timestamp": int(time.time()),
                "event_date": time.strftime('%Y-%m-%d'),
                "bitcoin_price": data['bitcoin']['usd'],
                "ethereum_price": data['ethereum']['usd'],
                "metadata": {
                    "source": "coingecko_api",
                    "schema_version": "2.0"
                }
            }

            # Serialize to JSON and send to Kafka
            self.producer.produce(
                'market_data', 
                key='crypto_update', 
                value=json.dumps(payload),
                callback=self.delivery_report
            )
            self.producer.flush()
            logger.info(f"Payload Streamed: BTC ${payload['bitcoin_price']}")
            
        except Exception as e:
            logger.error(f"Stream interrupted: {e}")

if __name__ == "__main__":
    market_engine = MarketProducer()
    # Simulate a live feed of 5 events
    for _ in range(5):
        market_engine.stream_market_data()
        time.sleep(5)