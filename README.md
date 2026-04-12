# Real-Time Crypto Volatility Pipeline

![Python](https://img.shields.io/badge/Python-3.14-blue) ![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-Broker-black) ![Apache Spark](https://img.shields.io/badge/Apache_Spark-Streaming-orange) ![InfluxDB](https://img.shields.io/badge/InfluxDB-Time_Series-purple) ![Docker](https://img.shields.io/badge/Docker-Containerized-blue)

## Overview

A real-time, fault-tolerant data pipeline built to ingest, process, and visualize high-frequency cryptocurrency trades. 

This project simulates a trading desk's infrastructure, connecting directly to the Binance WebSocket to calculate the standard deviation (volatility) and OHLCV metrics of Bitcoin in 1-minute tumbling windows. It features a decoupled streaming architecture and automated business-logic alerting.

## Architecture

```mermaid
graph TD
    A[Binance WebSocket] -->|Sends live trade data| B(Python Ingestion Script)
    B -->|Publishes JSON payloads| C{Apache Kafka}
    C -->|Is consumed by| D(Apache Spark Structured Streaming)
    D -->|Processes data in 1-min Tumbling Windows| E[(InfluxDB)]
    E -->|Is queried in real time by| F[Grafana Dashboard]
    F -->|Monitors and sends alerts| G[Slack Webhook Alert]
```

## Tech Stack & Engineering Decisions

- Ingestion (**Python/WebSockets**): Chosen for low-latency, persistent connections to financial APIs. Enforces strict UTC timestamps at the source to prevent downstream timezone bugs.
- Message Broker (**Apache Kafka**): Acts as the critical buffer. Decouples the ingestion layer from the processing engine, ensuring zero data loss if the downstream systems experience downtime or backpressure.
- Stream Processing (**Apache Spark**): Utilized PySpark Structured Streaming to handle windowed aggregations (standard deviation, min, max, volume) across continuous data streams.
- Storage (**InfluxDB**): A specialized time-series database chosen over relational databases to highly optimize the storage and querying of timestamped financial data.
- Observability (**Grafana & Slack**): Provides the stakeholder-facing visualization layer. Configured with automated webhook alerting to drive proactive business decisions when market volatility spikes.
- Infrastructure (**Docker Compose**): Containerizes the Kafka broker, InfluxDB, and Grafana for complete environment reproducibility.

## Quick Start

### Prerequisites:

- Docker and Docker Compose
- Python 3.8+
- Apache Spark (pyspark)
- JDK 17 or 21 (JDK 24 is not supported)

### Run the Pipeline:

1. **Clone the repository:**
   
   `git clone https://github.com/guinbraga/btc_data_pipeline.git`
   
   `cd btc_data_pipeline`
2. **Install package requirements**

   If using pip:
   
   `pip install -r requirements.txt`
3. **Set up environment variables:**

   Copy the example environment file to create your local config:
   
   `cp .env.example .env`
5. **Start the infrastructure:**

   Simply execute the startup script. It will boot the Docker network, launch the background ingestion layer, and attach the Spark processing engine to your terminal.
   
    `chmod +x start.sh`
   
   ` ./start.sh`

### Access the Dashboard:

Grafana dashboards are automatically provisioned via Infrastructure-as-Code on startup. Once running, navigate to http://localhost:3000 (User: admin, Password: grafana_demo_123) to view the real-time Grafana visualization

## Alerting and Observability

Grafana is able to query InfluxDB data to generate alerts to external sources. Below, an example with a low threshold (volatility >= 1) sending an alert to a Slack channel:

![Slack Alert Demonstration](assets/grafana_alert_demo.GIF)

## Project Structure

```text
├── grafana_provisioning/    # Dashboard-as-Code provisioning files
│   └── dashboards/
│       ├── default.yaml     # Grafana provider configuration
│       └── Crypto_Volatility.json # Exported dashboard layout
├── .env.example             # Template for required environment variables (secrets)
├── start.sh                 # Main execution script (handles Docker & Python processes)
├── docker-compose.yml       # Infrastructure definition (Kafka, Influx, Grafana)
├── ingestion.py             # WebSocket connection and Kafka Producer
├── stream_processor.py      # PySpark Kafka Consumer and InfluxDB foreachBatch writer
└── README.md                # Project documentation
```
