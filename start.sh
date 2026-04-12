#!/bin/bash

# Crypto Volatility Pipeline Startup Script

echo "Starting Pipeline..."

# Cleanup function to not leave ingestion.py up

cleanup() {
    echo ""
    echo "Stopping pipeline..."
    echo "Killing Binance ingestion script (PID: $INGEST_PID)..."
    kill $INGEST_PID
    echo "Pipeline succesfully shut down."
    exit
}

trap cleanup INT TERM # binds the cleanup to Ctrl + C

echo "Booting up Docker containers (Kafka, InfluxDB, Grafana)..."
docker compose up -d

echo "Waiting 10 seconds for Kafka brokers connections to be accepted..."
sleep 10

echo "Connecting to Binance WebSocket..."
python3 ingestion.py &
INGEST_PID=$!

echo "Starting Spark streaming..."
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 stream_processor.py
