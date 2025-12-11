# Setup Instructions (Advanced Architecture)

This project uses Docker to run the Confluent Platform.

## Prerequisites
- Docker Desktop (Allocated memory: 8GB+)
- Python 3.8+

## Quick Start

### 1. Start Support Infrastructure
Run the following command to start Zookeeper, Kafka, Schema Registry, and Control Center:
```bash
docker-compose up -d
```
*Note: This downloads large images (approx 5-10GB). Please ensure you have sufficient disk space.*

### 2. Verify Deployment
Open your browser to the Confluent Control Center:
http://localhost:9021

### 3. Run the Producer
Install dependencies:
```bash
pip install -r producer/requirements.txt
```

Run the producer script:
```bash
python producer/stock_producer.py
```
You should see output like: `Sent: AAPL @ $150.23`.

### 4. Configure S3 Sink (Optional)
To save data to S3, you need to post the configuration to Kafka Connect.
*Note: Update `connectors/s3-sink.json` with your real bucket name first.*

```bash
curl -X POST -H "Content-Type: application/json" \
    --data @connectors/s3-sink.json \
    http://localhost:8083/connectors
```

### 5. Stream Processing (ksqlDB)
To calculate real-time analytics:
1. Access ksqlDB CLI:
```bash
docker exec -it ksqldb-cli ksql http://ksqldb-server:8088
```
2. Paste the contents of `ksqldb/queries.sql` to create streams and tables.
