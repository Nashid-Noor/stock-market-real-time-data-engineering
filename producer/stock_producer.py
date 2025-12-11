import yfinance as yf
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField
import time
import json
import logging

# --- Configuration ---
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
SCHEMA_REGISTRY_URL = 'http://localhost:8081'
TOPIC_NAME = 'stock_market_real_time'
TICKER = 'AAPL'  # Apple Inc.

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# --- Avro Schema ---
# We define the schema here. In a real prod env, this might be in a separate .avsc file.
schema_str = """
{
  "type": "record",
  "name": "StockTick",
  "namespace": "com.dataengineering",
  "fields": [
    {"name": "ticker", "type": "string"},
    {"name": "price", "type": "double"},
    {"name": "timestamp", "type": "long"},
    {"name": "volume", "type": "long"}
  ]
}
"""

class StockTick(object):
    def __init__(self, ticker, price, timestamp, volume):
        self.ticker = ticker
        self.price = price
        self.timestamp = timestamp
        self.volume = volume

def stock_tick_to_dict(tick, ctx):
    return {
        "ticker": tick.ticker,
        "price": tick.price,
        "timestamp": tick.timestamp,
        "volume": tick.volume
    }

def delivery_report(err, msg):
    if err is not None:
        logger.error("Delivery failed for User record {}: {}".format(msg.key(), err))
        return
    logger.info('User record {} successfully produced to {} [{}] at offset {}'.format(
        msg.key(), msg.topic(), msg.partition(), msg.offset()))

def main():
    # 1. Setup Schema Registry Client
    schema_registry_conf = {'url': SCHEMA_REGISTRY_URL}
    schema_registry_client = SchemaRegistryClient(schema_registry_conf)

    # 2. Setup Avro Serializer
    avro_serializer = AvroSerializer(schema_registry_client,
                                     schema_str,
                                     stock_tick_to_dict)

    # 3. Setup Producer
    producer_conf = {'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS}
    producer = Producer(producer_conf)

    logger.info(f"Starting producer for {TICKER}...")

    while True:
        try:
            # Fetch latest data
            # Interval '1m' is the shortest free interval from Yahoo Finance
            data = yf.download(tickers=TICKER, period='1d', interval='1m', progress=False)
            
            if not data.empty:
                # Get the last row (most recent minute)
                latest = data.iloc[-1]
                
                # Create StockTick object
                # Note: Yahoo Finance timestamps are pandas Timestamps
                stock_tick = StockTick(
                    ticker=TICKER,
                    price=float(latest['Close']),
                    timestamp=int(latest.name.timestamp() * 1000), # Unix ms
                    volume=int(latest['Volume'])
                )

                # Serialize and Produce
                producer.produce(topic=TOPIC_NAME,
                                 key=stock_tick.ticker,
                                 value=avro_serializer(stock_tick, SerializationContext(TOPIC_NAME, MessageField.VALUE)),
                                 on_delivery=delivery_report)
                
                producer.poll(0)
                # logger.info(f"Sent: {stock_tick.ticker} @ ${stock_tick.price}")

            # Wait before next fetch (Simulating real-time, but yfinance is delayed/1m interval)
            time.sleep(10) # 10 seconds generic loop

        except Exception as e:
            logger.error(f"Error: {e}")
            time.sleep(5)

if __name__ == '__main__':
    main()
