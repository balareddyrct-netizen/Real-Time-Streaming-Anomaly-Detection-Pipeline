# 🛡️ Real-Time Streaming & Anomaly Detection Pipeline

A production-grade, fully Dockerized streaming data pipeline that ingests high-volume e-commerce clickstreams and financial transactions, detects anomalous behavior (fraud, bot activity, system failures) within seconds, and stores data for historical analysis.

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-7.6-231F20?logo=apachekafka&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-7.0-47A248?logo=mongodb&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-1.40-FF4B4B?logo=streamlit&logoColor=white)

---

## 🏗️ Architecture

```
┌─────────────────┐     ┌──────────────────────────────────────┐
│  Data Generator  │────▶│  Apache Kafka + Schema Registry       │
│  (Clickstream +  │     │  ┌─────────────────┐ ┌────────────┐  │
│   Transactions)  │     │  │ clickstream-events│ │transaction-│  │
└─────────────────┘     │  │                  │ │  events    │  │
                        │  └────────┬─────────┘ └─────┬──────┘  │
                        │           │                  │         │
                        └───────────┼──────────────────┼─────────┘
                                    │                  │
                              ┌─────▼──────────────────▼─────┐
                              │     Stream Processor          │
                              │  ┌─────────────────────────┐  │
                              │  │ Watermark Tracking       │  │
                              │  │ Windowed Aggregations    │  │
                              │  │ Anomaly Detection Rules  │  │
                              │  │ Dead Letter Queue (DLQ)  │  │
                              │  └──────┬───────────┬──────┘  │
                              └─────────┼───────────┼─────────┘
                                        │           │
                    ┌───────────────────┐│           │┌───────────────┐
                    │  MinIO (S3)       ◀┘           └▶  MongoDB     │
                    │  Parquet Data Lake│              │  Anomaly DB  │
                    └───────────────────┘              └──────┬───────┘
                                                              │
                                                    ┌─────────▼────────┐
                                                    │  Streamlit       │
                                                    │  Live Dashboard  │
                                                    └──────────────────┘
```

## ✨ Key Features

### Industry-Grade Stream Processing
- **Watermark-based event ordering** — Handles out-of-order data using bounded-out-of-orderness watermarks (configurable lateness tolerance)
- **Dead Letter Queue (DLQ)** — Malformed payloads are routed to a separate Kafka topic with enriched error metadata (base64 original payload, source topic/partition/offset, error type)
- **Stateful windowed aggregations** — Tumbling and sliding windows for counting events per user within time frames
- **Schema evolution** — Avro schemas registered in Confluent Schema Registry with backward compatibility

### Anomaly Detection Rules

| Rule | Window | Threshold | Severity |
|------|--------|-----------|----------|
| 🤖 Bot Detection | 30s tumbling | >50 page views/user | HIGH |
| 🛒 Rapid Cart | 10s tumbling | >20 cart adds/user | MEDIUM |
| 🌍 Geo-Impossible | 60s tumbling | >2 countries/user | HIGH |
| 🔀 Session Anomaly | Per-session | Purchase without cart | LOW |
| ⚡ Velocity Fraud | 5s sliding | >10 txns/user | CRITICAL |
| 💰 High Value | Per-event | Amount > $10,000 | HIGH |
| ✈️ Geo-Velocity | 60s tumbling | >3 countries/user | CRITICAL |
| 📊 Statistical Outlier | Running | Z-score > 3.0 | MEDIUM |
| 🌙 Unusual Hours | Per-event | 2-5 AM UTC | LOW |

### Data Pipeline
- **Avro serialization** with Confluent Schema Registry for data contract enforcement
- **Parquet data lake** on MinIO (S3-compatible) with date/hour partitioning
- **MongoDB** for fast anomaly reads with TTL indexes (auto-delete after 90 days)
- **~2% malformed event injection** for DLQ testing

---

## 🚀 Quick Start

### Prerequisites
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) with **≥8 GB RAM** allocated
- Docker Compose v2+

### Launch the Pipeline

```bash
# Clone and navigate to the project
cd "streaming anomaly data pipeline"

# Start all services (builds images on first run)
docker-compose up -d --build

# Watch the logs
docker-compose logs -f
```

### Access the Services

| Service | URL | Description |
|---------|-----|-------------|
| 📊 **Dashboard** | [http://localhost:8501](http://localhost:8501) | Streamlit live anomaly dashboard |
| 📋 **Schema Registry** | [http://localhost:8081/subjects](http://localhost:8081/subjects) | View registered Avro schemas |
| 🗄️ **MinIO Console** | [http://localhost:9001](http://localhost:9001) | Browse Parquet data lake (minioadmin/minioadmin123) |
| 🍃 **MongoDB** | `mongodb://admin:pipeline_secret_2024@localhost:27017` | Connect via Compass or mongosh |
| 📡 **Kafka** | `localhost:9092` | Kafka broker external port |

---

## 📁 Project Structure

```
streaming-anomaly-data-pipeline/
├── docker-compose.yml          # Full stack orchestration (9 services)
├── .env                        # Configuration & thresholds
│
├── schemas/                    # Avro schema definitions
│   ├── clickstream_event.avsc  # E-commerce clickstream schema
│   └── transaction_event.avsc  # Financial transaction schema
│
├── generator/                  # Data generation service
│   ├── Dockerfile
│   ├── generator.py            # Main entrypoint (Kafka producer)
│   ├── clickstream_generator.py # Realistic browsing sessions
│   └── transaction_generator.py # Financial transaction simulator
│
├── processor/                  # Stream processing service
│   ├── Dockerfile
│   ├── processor.py            # Main entrypoint (Kafka consumer)
│   ├── watermark.py            # Out-of-order event handling
│   ├── clickstream_processor.py # Clickstream anomaly rules
│   ├── transaction_processor.py # Transaction fraud rules
│   ├── dlq_handler.py          # Dead letter queue routing
│   └── sinks/
│       ├── mongo_sink.py       # Batched MongoDB writes
│       └── parquet_sink.py     # Parquet writes to MinIO
│
├── dashboard/                  # Streamlit visualization
│   ├── Dockerfile
│   ├── app.py                  # Main dashboard (overview metrics)
│   └── pages/
│       ├── 01_🚨_Live_Anomalies.py  # Real-time anomaly feed
│       ├── 02_💚_System_Health.py    # Pipeline health monitoring
│       └── 03_📈_Historical_Analysis.py # Historical trends
│
├── config/
│   ├── mongo-init.js           # MongoDB collections & indexes
│   └── minio-init.sh           # MinIO bucket creation
│
└── tests/
    ├── test_generators.py      # Data generator tests
    ├── test_processors.py      # Anomaly detection tests
    └── test_dlq.py             # DLQ handler tests
```

---

## ⚙️ Configuration

All settings are in `.env`. Key parameters:

| Variable | Default | Description |
|----------|---------|-------------|
| `GENERATOR_CLICKSTREAM_RATE` | 10 | Clickstream events per second |
| `GENERATOR_TRANSACTION_RATE` | 5 | Transaction events per second |
| `GENERATOR_MALFORMED_RATE` | 0.02 | % of events sent as malformed (DLQ testing) |
| `GENERATOR_ANOMALY_INJECTION_RATE` | 0.05 | % of events with anomalous patterns |
| `PROCESSOR_WATERMARK_LATENESS_SEC` | 10 | Allowed lateness for out-of-order events |
| `TRANSACTION_VELOCITY_THRESHOLD` | 10 | Max transactions per 5s window |
| `TRANSACTION_HIGH_VALUE_THRESHOLD` | 10000 | Dollar amount threshold |
| `CLICKSTREAM_BOT_THRESHOLD` | 50 | Max page views per 30s window |

---

## 🧪 Running Tests

```bash
# Install test dependencies
pip install faker

# Run all tests
python -m pytest tests/ -v

# Run specific test suites
python -m pytest tests/test_generators.py -v
python -m pytest tests/test_processors.py -v
python -m pytest tests/test_dlq.py -v
```

---

## 🛑 Stopping the Pipeline

```bash
# Stop all services
docker-compose down

# Stop and remove all data volumes
docker-compose down -v
```

---

## 📐 Technology Stack

- **Apache Kafka** (Confluent 7.6.0) — High-throughput message broker
- **Confluent Schema Registry** — Avro schema management with compatibility checking
- **MongoDB 7.0** — Anomaly storage with TTL indexes and aggregation pipelines
- **MinIO** — S3-compatible object storage for Parquet data lake
- **Streamlit** — Real-time dashboard with auto-refreshing fragments
- **Plotly** — Interactive charts (donut, area, bar, choropleth, heatmap)
- **PyArrow** — Parquet file creation with Snappy compression
- **Docker Compose** — Multi-service orchestration with health checks
