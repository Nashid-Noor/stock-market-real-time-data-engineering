-- Create a stream from the Kafka topic
CREATE STREAM stock_stream (
  ticker VARCHAR,
  price DOUBLE,
  timestamp BIGINT,
  volume BIGINT
) WITH (
  KAFKA_TOPIC='stock_market_real_time',
  VALUE_FORMAT='AVRO'
);

-- Create a table computing the moving average price per ticker
CREATE TABLE stock_stats AS
SELECT 
  ticker,
  LATEST_BY_OFFSET(price) AS current_price,
  AVG(price) AS avg_price_5min,
  MAX(price) AS max_price_5min,
  MIN(price) AS min_price_5min
FROM stock_stream
WINDOW TUMBLING (SIZE 5 MINUTES)
GROUP BY ticker
EMIT CHANGES;
