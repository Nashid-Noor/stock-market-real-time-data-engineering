# Stock Market Real-Time Data Engineering Project

## Introduction
This project demonstrates an End-To-End Data Engineering Pipeline for Real-Time Stock Market Data using Apache Kafka and Amazon Web Services (AWS). It simulates real-time stock data streaming, processing, and storage using a modern tech stack.

## Architecture

## Technology Stack
- **Languages**: Python, KSQL
- **Streaming Platform**: Confluent Platform (Docker)
    - Apache Kafka & Zookeeper
    - Schema Registry (Avro)
    - Kafka Connect
    - ksqlDB
    - Control Center
- **Cloud Provider**: AWS
    - S3 (Simple Storage Service)

## Dataset
This project fetches **Real-Time Live Stock Data** using the Yahoo Finance API (`yfinance`).

## Getting Started
1. **Start Infrastructure**: `docker-compose up -d`
2. **Install Requirements**: `pip install -r producer/requirements.txt`
3. **Run Producer**: `python producer/stock_producer.py`
4. **Monitor**: Open [Control Center](http://localhost:9021) to see your topics and streams.



For detailed cleanup and architecture setup, please refer to [SETUP.md](SETUP.md).
